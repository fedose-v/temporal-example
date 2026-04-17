# Temporal.io Integration Guide for Go

## 📖 Введение и цели внедрения

Данное руководство описывает **безопасное, поэтапное внедрение Temporal.io** в существующий Go-сервис без остановки продакшена. Temporal заменяет нестабильные механизмы фоновых задач (cron, asynq, goroutine-пулы) на надёжные, персистентные, observable workflow с гарантиями at-least-once и exactly-once семантикой.

**Цели:**
- Нулевой даунтайм при миграции (zero-downtime deployment)
- Детерминированные workflow без race conditions
- Полная observability: трейсы, метрики, структурированные логи
- Соответствие требованиям GDPR, PCI-DSS, внутреннего аудита
- Корректный graceful shutdown и откат без потери состояния

---

## 🧩 Архитектурная схема

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Your Go Application                          │
│                                                                     │
│  ┌──────────────┐   feature-flag   ┌──────────────────────────────┐ │
│  │  HTTP Layer  │ ────────────────▶│  Workflow Starter (client)   │ │
│  │  (Gin/Echo)  │                  └──────────────┬───────────────┘ │
│  └──────────────┘                                 │ gRPC + mTLS     │
└──────────────────────────────────────────────────-│-────────────────┘
                                                    ▼
                                    ┌───────────────────────────┐
                                    │    Temporal Server / Cloud│
                                    │  ┌─────────────────────┐  │
                                    │  │   Frontend Service  │  │
                                    │  │   History Service   │  │
                                    │  │   Matching Service  │  │
                                    │  │   Worker Service    │  │
                                    │  └─────────────────────┘  │
                                    │        │         │         │
                                    │  Cassandra / PostgreSQL    │
                                    └──────────────────-─────────┘
                                                    │
                            ┌───────────────────────┼──────────────────────┐
                            ▼                       ▼                      ▼
               ┌─────────────────────┐  ┌─────────────────────┐  ┌─────────────────┐
               │  Worker Pod (K8s)   │  │  Worker Pod (K8s)   │  │  Worker Pod ... │
               │  ┌───────────────┐  │  │  ┌───────────────┐  │  │                 │
               │  │  Workflows    │  │  │  │  Workflows    │  │  │                 │
               │  │  Activities   │  │  │  │  Activities   │  │  │                 │
               │  └───────────────┘  │  │  └───────────────┘  │  │                 │
               └─────────────────────┘  └─────────────────────┘  └─────────────────┘
                            │
               ┌────────────▼──────────┐
               │   Observability Stack │
               │  Prometheus / OTel    │
               │  Grafana / Jaeger     │
               │  Temporal Web UI      │
               └───────────────────────┘

Flow: Legacy → [Feature Flag] → Dual-Write → Temporal-Only
```

---

## 📦 Предварительные требования

### Go-модули

```bash
go get go.temporal.io/sdk@latest
go get go.temporal.io/sdk/client
go get go.temporal.io/sdk/worker
go get go.temporal.io/sdk/workflow
go get go.temporal.io/sdk/activity
go get go.temporal.io/sdk/temporal
go get go.temporal.io/sdk/contrib/opentelemetry
go get go.uber.org/zap
go get go.opentelemetry.io/otel
go get go.opentelemetry.io/otel/exporters/prometheus
go get github.com/prometheus/client_golang/prometheus
go get google.golang.org/grpc
```

Минимальный `go.mod`:

```go
module github.com/your-org/your-service

go 1.21

require (
    go.temporal.io/sdk v1.29.1
    go.uber.org/zap v1.27.0
    go.opentelemetry.io/otel v1.28.0
    go.opentelemetry.io/otel/exporters/prometheus v0.50.0
    google.golang.org/grpc v1.64.0
)
```

### Temporal Server (self-hosted)

```yaml
# docker-compose.yml (dev/staging)
version: "3.8"
services:
  temporal:
    image: temporalio/auto-setup:1.24.2
    ports:
      - "7233:7233"
    environment:
      - DB=postgresql
      - DB_PORT=5432
      - POSTGRES_USER=temporal
      - POSTGRES_PWD=[ЗАПОЛНИТЬ: пароль из vault/secrets-manager]
      - POSTGRES_SEEDS=postgres
    depends_on:
      - postgres

  temporal-ui:
    image: temporalio/ui:2.28.0
    ports:
      - "8080:8080"
    environment:
      - TEMPORAL_ADDRESS=temporal:7233

  postgres:
    image: postgres:15-alpine
    environment:
      POSTGRES_PASSWORD: [ЗАПОЛНИТЬ]
      POSTGRES_USER: temporal
```

### Temporal Cloud (prod)

```bash
# Установка tcld
brew install temporalio/brew/tcld  # или скачать бинарь под linux/amd64

# Создание namespace
tcld namespace create \
  --namespace your-org.namespace \
  --region us-east-1 \
  --retention-days 30

# Генерация клиентских сертификатов
openssl req -x509 -newkey rsa:4096 -keyout client.key -out client.crt \
  -days 365 -nodes -subj "/CN=your-service-worker"
```

### Kubernetes (prod workers)

```yaml
# k8s/worker-deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: temporal-worker
  namespace: your-namespace
spec:
  replicas: 3
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxUnavailable: 1
      maxSurge: 1
  selector:
    matchLabels:
      app: temporal-worker
  template:
    metadata:
      labels:
        app: temporal-worker
    spec:
      terminationGracePeriodSeconds: 120  # должен быть > максимального activity timeout
      containers:
        - name: worker
          image: your-registry/your-service:latest
          command: ["./worker"]
          env:
            - name: TEMPORAL_HOST_PORT
              valueFrom:
                secretKeyRef:
                  name: temporal-secrets
                  key: host-port
            - name: TEMPORAL_TLS_CERT
              valueFrom:
                secretKeyRef:
                  name: temporal-tls
                  key: client.crt
            - name: TEMPORAL_TLS_KEY
              valueFrom:
                secretKeyRef:
                  name: temporal-tls
                  key: client.key
          lifecycle:
            preStop:
              exec:
                command: ["/bin/sh", "-c", "sleep 5"]
          resources:
            requests:
              cpu: "250m"
              memory: "256Mi"
            limits:
              cpu: "1"
              memory: "512Mi"
```

---

## 🔐 Безопасность и Compliance

### mTLS-подключение

```go
// internal/temporal/client.go
package temporal

import (
    "crypto/tls"
    "crypto/x509"
    "os"

    "go.temporal.io/sdk/client"
    "google.golang.org/grpc"
    "google.golang.org/grpc/credentials"
    "google.golang.org/grpc/keepalive"
)

type Config struct {
    HostPort  string
    Namespace string
    CertPath  string
    KeyPath   string
    CAPath    string // пустая строка = системные CA (Temporal Cloud)
}

func NewClient(cfg Config) (client.Client, error) {
    tlsCfg, err := buildTLSConfig(cfg)
    if err != nil {
        return nil, err
    }

    return client.Dial(client.Options{
        HostPort:  cfg.HostPort,
        Namespace: cfg.Namespace,
        ConnectionOptions: client.ConnectionOptions{
            TLS: tlsCfg,
            DialOptions: []grpc.DialOption{
                grpc.WithKeepaliveParams(keepalive.ClientParameters{
                    Time:                10 * time.Second,
                    Timeout:             5 * time.Second,
                    PermitWithoutStream: true,
                }),
            },
            MaxPayloadSize: 4 * 1024 * 1024, // 4 MiB — не превышать лимит Temporal
        },
    })
}

func buildTLSConfig(cfg Config) (*tls.Config, error) {
    cert, err := tls.LoadX509KeyPair(cfg.CertPath, cfg.KeyPath)
    if err != nil {
        return nil, fmt.Errorf("load client cert: %w", err)
    }

    tlsCfg := &tls.Config{
        Certificates: []tls.Certificate{cert},
        MinVersion:   tls.VersionTLS12,
    }

    if cfg.CAPath != "" {
        caPEM, err := os.ReadFile(cfg.CAPath)
        if err != nil {
            return nil, fmt.Errorf("read CA: %w", err)
        }
        pool := x509.NewCertPool()
        if !pool.AppendCertsFromPEM(caPEM) {
            return nil, fmt.Errorf("invalid CA PEM")
        }
        tlsCfg.RootCAs = pool
    }

    return tlsCfg, nil
}
```

### Ротация сертификатов

```go
// Использовать sidecar (cert-manager + Vault Agent) для авто-ротации.
// Воркер читает сертификаты при каждом Dial через func-опции.
// При ротации — перезапуск пода через rolling update без остановки workflow.
//
// [ЗАПОЛНИТЬ: путь к cert-manager issuer или Vault PKI mount]
```

### Изоляция воркеров

```go
// Разные task queues = разные воркеры = изоляция blast radius
const (
    TaskQueueCritical = "critical-payments"   // выделенный пул
    TaskQueueStandard = "standard-processing" // общий пул
    TaskQueueBatch    = "batch-jobs"          // низкоприоритетный пул
)
```

### Управление секретами

```go
// НЕ хранить секреты в payload workflow/activity.
// Передавать только идентификаторы (ID записи в vault, arn ресурса).
// Activity сам получает секрет из Vault/AWS SM по ID.

func FetchPaymentActivity(ctx context.Context, secretID string) (PaymentResult, error) {
    secret, err := vaultClient.GetSecret(ctx, secretID) // [ЗАПОЛНИТЬ: vault client]
    if err != nil {
        return PaymentResult{}, err
    }
    // использовать secret.Data...
}
```

### Аудит

```go
// Включить Data Converter с шифрованием для PCI-DSS / GDPR
// go.temporal.io/sdk/converter
//
// [ЗАПОЛНИТЬ: реализовать шифрующий DataConverter если payload содержит PII/CHD]
// Пример: https://github.com/temporalio/samples-go/tree/main/encryption
```

---

## 🛠️ Пошаговое внедрение

### Фаза 0: Подготовка

**Цель:** инфраструктура готова, код не изменён, нет влияния на продакшн.

```bash
# 1. Развернуть Temporal Server в staging
docker-compose up -d

# 2. Создать namespace
tctl --namespace your-namespace namespace register --retention 7

# 3. Настроить мониторинг (Prometheus scrape config)
# [ЗАПОЛНИТЬ: добавить scrape job в prometheus.yml]

# 4. Подготовить feature-flag систему
# [ЗАПОЛНИТЬ: интеграция с LaunchDarkly / Unleash / собственной системой флагов]
```

**Структура директорий:**

```
your-service/
├── cmd/
│   ├── api/          # существующий сервис
│   └── worker/       # новый бинарь воркера
├── internal/
│   ├── temporal/
│   │   ├── client.go
│   │   ├── worker.go
│   │   └── interceptor.go
│   ├── workflow/
│   │   ├── order_workflow.go
│   │   └── order_workflow_test.go
│   └── activity/
│       ├── payment_activity.go
│       └── notification_activity.go
└── go.mod
```

---

### Фаза 1: Пилот (canary worker)

**Цель:** один workflow на одном воркере, трафик не мигрирован.

#### Определение workflow

```go
// internal/workflow/order_workflow.go
package workflow

import (
    "time"

    "go.temporal.io/sdk/temporal"
    "go.temporal.io/sdk/workflow"
)

type OrderInput struct {
    OrderID    string
    CustomerID string
    Amount     int64
}

type OrderResult struct {
    TransactionID string
    Status        string
}

// OrderWorkflow — детерминированный, без внешних вызовов, без глобального состояния.
func OrderWorkflow(ctx workflow.Context, input OrderInput) (OrderResult, error) {
    logger := workflow.GetLogger(ctx)
    logger.Info("order workflow started", "orderID", input.OrderID)

    // Корректный таймаут через workflow.Context, НЕ context.Context
    activityOpts := workflow.ActivityOptions{
        StartToCloseTimeout: 30 * time.Second,
        HeartbeatTimeout:    10 * time.Second,
        RetryPolicy: &temporal.RetryPolicy{
            InitialInterval:        time.Second,
            BackoffCoefficient:     2.0,
            MaximumInterval:        30 * time.Second,
            MaximumAttempts:        5,
            NonRetryableErrorTypes: []string{"InvalidInputError", "InsufficientFundsError"},
        },
    }
    ctx = workflow.WithActivityOptions(ctx, activityOpts)

    var paymentResult PaymentResult
    if err := workflow.ExecuteActivity(ctx, ProcessPaymentActivity, input).Get(ctx, &paymentResult); err != nil {
        return OrderResult{}, fmt.Errorf("payment failed: %w", err)
    }

    // workflow.Sleep — детерминированный, НЕ time.Sleep
    _ = workflow.Sleep(ctx, 2*time.Second)

    if err := workflow.ExecuteActivity(ctx, SendNotificationActivity, paymentResult).Get(ctx, nil); err != nil {
        logger.Warn("notification failed, continuing", "error", err)
    }

    return OrderResult{
        TransactionID: paymentResult.TransactionID,
        Status:        "completed",
    }, nil
}
```

#### Определение activities

```go
// internal/activity/payment_activity.go
package activity

import (
    "context"
    "fmt"

    "go.temporal.io/sdk/activity"
)

type PaymentResult struct {
    TransactionID string
}

// ProcessPaymentActivity — все side-effects только здесь, не в workflow.
func ProcessPaymentActivity(ctx context.Context, input workflow.OrderInput) (PaymentResult, error) {
    logger := activity.GetLogger(ctx)

    // Heartbeat для долгих операций — обязательно для HeartbeatTimeout
    activity.RecordHeartbeat(ctx, "starting payment")

    txID, err := paymentGateway.Charge(ctx, input.CustomerID, input.Amount)
    if err != nil {
        // Классифицировать ошибку: retryable vs non-retryable
        if isInsufficientFunds(err) {
            return PaymentResult{}, temporal.NewNonRetryableApplicationError(
                "insufficient funds", "InsufficientFundsError", err,
            )
        }
        return PaymentResult{}, fmt.Errorf("charge failed: %w", err)
    }

    activity.RecordHeartbeat(ctx, "payment completed")
    logger.Info("payment processed", "txID", txID)

    return PaymentResult{TransactionID: txID}, nil
}
```

#### Регистрация и запуск воркера

```go
// cmd/worker/main.go
package main

import (
    "context"
    "os"
    "os/signal"
    "syscall"
    "time"

    "go.temporal.io/sdk/worker"
    "go.uber.org/zap"

    inttemporal "github.com/your-org/your-service/internal/temporal"
    "github.com/your-org/your-service/internal/activity"
    "github.com/your-org/your-service/internal/workflow"
)

func main() {
    logger, _ := zap.NewProduction()
    defer logger.Sync()

    cfg := inttemporal.Config{
        HostPort:  os.Getenv("TEMPORAL_HOST_PORT"),
        Namespace: os.Getenv("TEMPORAL_NAMESPACE"),
        CertPath:  os.Getenv("TEMPORAL_TLS_CERT"),
        KeyPath:   os.Getenv("TEMPORAL_TLS_KEY"),
    }

    c, err := inttemporal.NewClient(cfg)
    if err != nil {
        logger.Fatal("temporal client", zap.Error(err))
    }
    defer c.Close()

    w := worker.New(c, inttemporal.TaskQueueCritical, worker.Options{
        MaxConcurrentActivityExecutionSize:      10,
        MaxConcurrentWorkflowTaskExecutionSize:  10,
        // Не использовать глобальные переменные в обработчиках воркера
    })

    w.RegisterWorkflow(workflow.OrderWorkflow)
    w.RegisterActivity(activity.ProcessPaymentActivity)
    w.RegisterActivity(activity.SendNotificationActivity)

    if err := w.Start(); err != nil {
        logger.Fatal("worker start", zap.Error(err))
    }

    // Graceful shutdown
    quit := make(chan os.Signal, 1)
    signal.Notify(quit, syscall.SIGTERM, syscall.SIGINT)
    <-quit

    logger.Info("shutting down worker...")

    // Stop принимает активные workflow/activity и ждёт их завершения
    w.Stop()

    logger.Info("worker stopped")
}
```

---

### Фаза 2: Параллельный запуск (dual-write)

**Цель:** новые задачи идут в Temporal, старая система продолжает работать.

```go
// internal/service/order_service.go
package service

type OrderService struct {
    legacyQueue    LegacyQueue      // существующий механизм
    temporalClient client.Client
    flags          FeatureFlags
}

func (s *OrderService) ProcessOrder(ctx context.Context, order Order) error {
    if s.flags.IsEnabled(ctx, "temporal-order-processing") {
        // Новый путь: запуск workflow
        _, err := s.temporalClient.ExecuteWorkflow(ctx,
            client.StartWorkflowOptions{
                ID:                    fmt.Sprintf("order-%s", order.ID),
                TaskQueue:             temporal.TaskQueueCritical,
                WorkflowExecutionTimeout: 24 * time.Hour,
                WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
                RetryPolicy: &temporal.RetryPolicy{
                    MaximumAttempts: 1, // внутренняя логика retry в workflow
                },
            },
            workflow.OrderWorkflow,
            workflow.OrderInput{
                OrderID:    order.ID,
                CustomerID: order.CustomerID,
                Amount:     order.Amount,
            },
        )
        return err
    }

    // Старый путь: legacy queue
    return s.legacyQueue.Enqueue(ctx, order)
}
```

**Валидация dual-write:**

```bash
# Сравнить результаты обоих систем в staging перед переключением продакшн
# [ЗАПОЛНИТЬ: shadow-mode сравнение, метрики расхождений]
```

---

### Фаза 3: Миграция трафика

**Цель:** постепенное увеличение процента трафика через Temporal (canary rollout).

```go
// Постепенное увеличение: 1% → 10% → 50% → 100%
// Контролируется через feature-flag (процентный rollout)
// Мониторить: error rate, latency p99, workflow failure rate
// Критерий отката: error rate > 0.1% или latency p99 > 2x baseline

// [ЗАПОЛНИТЬ: конфигурация процентного rollout в вашей feature-flag системе]
```

**Метрики для принятия решения:**

```
temporal_workflow_failed_total          < baseline + 5%
temporal_activity_execution_failed_total < 1%
temporal_workflow_task_execution_latency_seconds{p99} < 500ms
```

---

### Фаза 4: Полный переход и отключение legacy

```go
// После 100% rollout и стабильной работы ≥ 2 недели:
// 1. Удалить feature-flag проверку
// 2. Удалить legacyQueue из OrderService
// 3. Остановить legacy workers
// 4. Дождаться завершения in-flight legacy задач (мониторить очередь)
// 5. Удалить legacy код, схему БД legacy-таблиц

// [ЗАПОЛНИТЬ: чеклист финального отключения с датами и ответственными]
```

---

## 🧪 Стратегия тестирования

### Unit-тесты workflow (testsuite)

```go
// internal/workflow/order_workflow_test.go
package workflow_test

import (
    "testing"

    "github.com/stretchr/testify/mock"
    "github.com/stretchr/testify/suite"
    "go.temporal.io/sdk/testsuite"

    "github.com/your-org/your-service/internal/activity"
    "github.com/your-org/your-service/internal/workflow"
)

type OrderWorkflowTestSuite struct {
    suite.Suite
    testsuite.WorkflowTestSuite
    env *testsuite.TestWorkflowEnvironment
}

func (s *OrderWorkflowTestSuite) SetupTest() {
    s.env = s.NewTestWorkflowEnvironment()
}

func (s *OrderWorkflowTestSuite) TearDownTest() {
    s.env.AssertExpectations(s.T())
}

func (s *OrderWorkflowTestSuite) Test_OrderWorkflow_Success() {
    input := workflow.OrderInput{
        OrderID:    "order-123",
        CustomerID: "cust-456",
        Amount:     1000,
    }

    // Мок activity — НЕ вызывать реальные внешние системы
    s.env.OnActivity(activity.ProcessPaymentActivity, mock.Anything, input).
        Return(activity.PaymentResult{TransactionID: "tx-789"}, nil)

    s.env.OnActivity(activity.SendNotificationActivity, mock.Anything, mock.Anything).
        Return(nil)

    s.env.ExecuteWorkflow(workflow.OrderWorkflow, input)

    s.True(s.env.IsWorkflowCompleted())
    s.NoError(s.env.GetWorkflowError())

    var result workflow.OrderResult
    s.NoError(s.env.GetWorkflowResult(&result))
    s.Equal("tx-789", result.TransactionID)
    s.Equal("completed", result.Status)
}

func (s *OrderWorkflowTestSuite) Test_OrderWorkflow_PaymentFails_Retries() {
    input := workflow.OrderInput{OrderID: "order-124", CustomerID: "cust-457", Amount: 500}

    callCount := 0
    s.env.OnActivity(activity.ProcessPaymentActivity, mock.Anything, input).
        Return(func(ctx context.Context, i workflow.OrderInput) (activity.PaymentResult, error) {
            callCount++
            if callCount < 3 {
                return activity.PaymentResult{}, errors.New("transient error")
            }
            return activity.PaymentResult{TransactionID: "tx-retry"}, nil
        })

    s.env.OnActivity(activity.SendNotificationActivity, mock.Anything, mock.Anything).
        Return(nil)

    s.env.ExecuteWorkflow(workflow.OrderWorkflow, input)
    s.True(s.env.IsWorkflowCompleted())
    s.NoError(s.env.GetWorkflowError())
}

func TestOrderWorkflowSuite(t *testing.T) {
    suite.Run(t, new(OrderWorkflowTestSuite))
}
```

### Unit-тесты activities

```go
// internal/activity/payment_activity_test.go
func TestProcessPaymentActivity(t *testing.T) {
    testSuite := &testsuite.WorkflowTestSuite{}
    env := testSuite.NewTestActivityEnvironment()

    env.RegisterActivity(ProcessPaymentActivity)

    val, err := env.ExecuteActivity(ProcessPaymentActivity, workflow.OrderInput{
        OrderID:    "order-001",
        CustomerID: "cust-001",
        Amount:     100,
    })

    require.NoError(t, err)
    var result PaymentResult
    require.NoError(t, val.Get(&result))
    assert.NotEmpty(t, result.TransactionID)
}
```

### Race detector

```bash
go test -race ./internal/workflow/... ./internal/activity/...
```

### Детерминизм workflow

```bash
# Temporal SDK автоматически проверяет детерминизм при replay.
# Для явной проверки используйте replayer:
go test -run TestWorkflowDeterminism ./internal/workflow/...
```

```go
// Проверка детерминизма через replayer
func TestOrderWorkflowDeterminism(t *testing.T) {
    replayer, err := worker.NewWorkflowReplayer()
    require.NoError(t, err)
    replayer.RegisterWorkflow(workflow.OrderWorkflow)

    // [ЗАПОЛНИТЬ: загрузить историю из файла или Temporal API]
    // err = replayer.ReplayWorkflowHistoryFromFile(logger, "testdata/order_history.json")
    // require.NoError(t, err)
}
```

### Интеграционные тесты

```bash
# docker-compose с реальным Temporal Server
docker-compose -f docker-compose.test.yml up -d temporal

# Запуск интеграционных тестов
TEMPORAL_HOST_PORT=localhost:7233 \
TEMPORAL_NAMESPACE=default \
go test -tags integration -timeout 120s ./integration/...
```

```go
//go:build integration

// integration/order_workflow_integration_test.go
func TestOrderWorkflow_Integration(t *testing.T) {
    c, err := client.Dial(client.Options{HostPort: "localhost:7233"})
    require.NoError(t, err)
    defer c.Close()

    w := worker.New(c, "test-queue", worker.Options{})
    w.RegisterWorkflow(workflow.OrderWorkflow)
    w.RegisterActivity(activity.ProcessPaymentActivity)
    w.RegisterActivity(activity.SendNotificationActivity)
    require.NoError(t, w.Start())
    defer w.Stop()

    ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()

    run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
        ID:        "integration-test-" + uuid.New().String(),
        TaskQueue: "test-queue",
    }, workflow.OrderWorkflow, workflow.OrderInput{
        OrderID:    "test-order",
        CustomerID: "test-customer",
        Amount:     100,
    })
    require.NoError(t, err)

    var result workflow.OrderResult
    require.NoError(t, run.Get(ctx, &result))
    assert.Equal(t, "completed", result.Status)
}
```

### CI/CD pipeline

```yaml
# .github/workflows/ci.yml
name: CI

on: [push, pull_request]

jobs:
  test:
    runs-on: ubuntu-latest
    services:
      temporal:
        image: temporalio/auto-setup:1.24.2
        ports:
          - 7233:7233

    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-go@v5
        with:
          go-version: "1.21"

      - name: Lint
        uses: golangci/golangci-lint-action@v6
        with:
          version: latest

      - name: Unit tests with race detector
        run: go test -race -count=1 ./internal/...

      - name: Integration tests
        run: go test -tags integration -timeout 120s -count=1 ./integration/...
        env:
          TEMPORAL_HOST_PORT: localhost:7233
          TEMPORAL_NAMESPACE: default
```

---

## 📊 Мониторинг, логирование и алертинг

### OpenTelemetry + Temporal

```go
// internal/temporal/interceptor.go
package temporal

import (
    "go.opentelemetry.io/otel"
    "go.temporal.io/sdk/contrib/opentelemetry"
    "go.temporal.io/sdk/interceptor"
)

func NewTracingInterceptor() (interceptor.Interceptor, error) {
    tracer := otel.Tracer("temporal-worker")
    return opentelemetry.NewTracingInterceptor(opentelemetry.TracerOptions{
        Tracer: tracer,
    })
}

// Добавить в worker.Options:
// Interceptors: []interceptor.WorkerInterceptor{tracingInterceptor},
```

### Prometheus метрики

```go
// internal/temporal/metrics.go
package temporal

import (
    "github.com/prometheus/client_golang/prometheus"
    "github.com/uber-go/tally/v4"
    tallyprom "github.com/uber-go/tally/v4/prometheus"
    "go.temporal.io/sdk/client"
)

func NewMetricsHandler() (tally.Scope, io.Closer) {
    reporter := tallyprom.NewReporter(tallyprom.Options{
        Registerer: prometheus.DefaultRegisterer,
    })
    scope, closer := tally.NewRootScope(tally.ScopeOptions{
        Prefix:         "temporal",
        Tags:           map[string]string{"service": "your-service"},
        Reporter:       reporter,
        SeparatorFormat: "_",
    }, time.Second)
    return scope, closer
}

// Передать в client.Options:
// MetricsHandler: sdktally.NewMetricsHandler(scope),
```

### Структурированные логи (Zap)

```go
// internal/temporal/logger.go
package temporal

import (
    "go.temporal.io/sdk/log"
    "go.uber.org/zap"
)

type zapAdapter struct{ logger *zap.Logger }

func NewZapLogger(z *zap.Logger) log.Logger {
    return &zapAdapter{logger: z}
}

func (a *zapAdapter) Debug(msg string, keyvals ...interface{}) {
    a.logger.Sugar().Debugw(msg, keyvals...)
}
func (a *zapAdapter) Info(msg string, keyvals ...interface{}) {
    a.logger.Sugar().Infow(msg, keyvals...)
}
func (a *zapAdapter) Warn(msg string, keyvals ...interface{}) {
    a.logger.Sugar().Warnw(msg, keyvals...)
}
func (a *zapAdapter) Error(msg string, keyvals ...interface{}) {
    a.logger.Sugar().Errorw(msg, keyvals...)
}
```

### Prometheus алерты

```yaml
# prometheus/alerts.yml
groups:
  - name: temporal
    rules:
      - alert: TemporalStuckWorkflow
        expr: temporal_workflow_endtoend_latency_seconds{quantile="0.99"} > 3600
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Workflow stuck > 1h"

      - alert: TemporalActivityFailureRate
        expr: |
          rate(temporal_activity_execution_failed_total[5m]) /
          rate(temporal_activity_execution_total[5m]) > 0.05
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "Activity failure rate > 5%"

      - alert: TemporalWorkerLatency
        expr: temporal_workflow_task_execution_latency_seconds{quantile="0.99"} > 0.5
        for: 3m
        labels:
          severity: warning
        annotations:
          summary: "Worker task latency p99 > 500ms"

      - alert: TemporalWorkerDown
        expr: absent(temporal_worker_start_total) == 1
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "No temporal workers running"
```

### Grafana дашборд

```
[ЗАПОЛНИТЬ: импортировать официальный Temporal Grafana dashboard ID 10559
или создать кастомный с метриками:
- temporal_workflow_completed_total by status
- temporal_activity_execution_failed_total
- temporal_workflow_task_execution_latency_seconds
- temporal_sticky_cache_hit / temporal_sticky_cache_miss
- temporal_worker_task_slots_available]
```

---

## 🔄 План отката и аварийного восстановления

### Стратегия отката

```
Сценарий 1: Баг в новом workflow (Фаза 2-3)
─────────────────────────────────────────────
1. Откатить feature-flag до 0% трафика (< 1 минута)
2. In-flight workflow в Temporal завершатся по своей логике
3. Новые задачи идут в legacy queue
4. Анализ и фикс, затем повторный canary deploy

Сценарий 2: Temporal Server недоступен
───────────────────────────────────────
1. Client.ExecuteWorkflow вернёт ошибку — сервис деградирует gracefully
2. Включить circuit breaker / fallback на legacy queue
3. После восстановления Temporal — workflow с persistent state продолжат выполнение
4. Задачи, упавшие до старта — перезапустить через DLQ / retry механизм

Сценарий 3: Критичный баг в Фазе 4 (legacy уже отключён)
──────────────────────────────────────────────────────────
1. Deploy hotfix-версии воркера
2. Temporal автоматически пикает задачи после восстановления воркера
3. При необходимости — terminate stuck workflows через tctl/UI и реиграть
```

### Команды аварийного управления

```bash
# Список running workflows
tctl workflow list --namespace your-namespace --status running

# Terminate workflow
tctl workflow terminate --workflow_id order-123 --reason "emergency rollback"

# Reset workflow до точки
tctl workflow reset --workflow_id order-123 \
  --event_id 5 \
  --reason "fix applied, replay from checkpoint"

# Batch terminate (осторожно!)
tctl workflow list --namespace your-namespace --status running \
  --query "WorkflowType='OrderWorkflow' AND StartTime > '2024-01-01T00:00:00Z'" | \
  tctl workflow batch terminate --reason "emergency"
```

### RPO/RTO

```
RPO (Recovery Point Objective):
  - Temporal persists all state in DB — потеря данных = 0 при наличии DB backups
  - [ЗАПОЛНИТЬ: настроить point-in-time recovery для PostgreSQL/Cassandra]

RTO (Recovery Time Objective):
  - Worker restart: < 30 секунд (K8s rolling update)
  - Temporal Server restart: < 2 минуты
  - Полное восстановление из backup: [ЗАПОЛНИТЬ: измерить в staging]
```

---

## 🚨 Production Readiness Checklist

### Инфраструктура

- [ ] Temporal Server задеплоен с HA (≥ 3 поды), persistent storage настроен
- [ ] mTLS включён, сертификаты в secrets-manager, ротация настроена
- [ ] Namespace создан с корректным retention period
- [ ] Отдельные task queues для critical / standard / batch нагрузок
- [ ] `terminationGracePeriodSeconds` в K8s > максимального `StartToCloseTimeout`
- [ ] Resource limits/requests выставлены для worker pods
- [ ] PodDisruptionBudget настроен (`maxUnavailable: 1`)

### Код

- [ ] Все workflow детерминированы (нет `time.Now()`, `rand`, `os.*`, HTTP-вызовов)
- [ ] Все side-effects вынесены в activities
- [ ] `workflow.Context` используется в workflow, `context.Context` — в activities
- [ ] `activity.RecordHeartbeat` вызывается в долгих activities (> HeartbeatTimeout/2)
- [ ] Non-retryable ошибки явно указаны в `RetryPolicy`
- [ ] `WorkflowIDReusePolicy` настроен для идемпотентности
- [ ] Нет глобальных переменных с состоянием в пакетах workflow/activity
- [ ] Payload < 4 MiB (Temporal ограничение)
- [ ] PII/CHD не хранится в payload (использовать DataConverter с шифрованием)

### Observability

- [ ] OpenTelemetry tracer настроен и экспортирует в Jaeger/Tempo
- [ ] Prometheus метрики экспортируются (`/metrics` endpoint на воркере)
- [ ] Алерты на `StuckWorkflow`, `ActivityFailureRate`, `WorkerDown` настроены
- [ ] Zap/slog логи структурированы, correlation ID пробрасывается
- [ ] Temporal Web UI доступен (с RBAC) для операционного мониторинга

### Тестирование

- [ ] Unit-тесты workflow через `testsuite.TestWorkflowEnvironment`
- [ ] Все activities покрыты unit-тестами с моками внешних зависимостей
- [ ] Race detector (`-race`) включён в CI
- [ ] Интеграционные тесты против реального Temporal Server в CI
- [ ] Детерминизм workflow проверен через replayer

### Операционные процедуры

- [ ] Runbook для аварийного terminate/reset workflow задокументирован
- [ ] DB backup и процедура восстановления протестированы в staging
- [ ] Canary rollout процедура задокументирована и протестирована
- [ ] On-call знает как использовать tctl и Temporal Web UI

---

## ❓ FAQ и типичные ошибки в Go + Temporal

### `time.Sleep` vs `workflow.Sleep`

```go
// ❌ НЕПРАВИЛЬНО — недетерминировано, блокирует goroutine
time.Sleep(5 * time.Minute)

// ✅ ПРАВИЛЬНО — детерминировано, не блокирует
_ = workflow.Sleep(ctx, 5*time.Minute)
```

### Глобальные переменные в workflow

```go
// ❌ НЕПРАВИЛЬНО — race condition при параллельных workflow
var counter int
func MyWorkflow(ctx workflow.Context) error {
    counter++ // undefined behavior
    ...
}

// ✅ ПРАВИЛЬНО — состояние в activity или передавать через параметры
func MyWorkflow(ctx workflow.Context, state State) error {
    // используем только переданные данные и детерминированные вызовы SDK
}
```

### HTTP-вызовы в workflow

```go
// ❌ НЕПРАВИЛЬНО — недетерминировано, нарушает replay
func MyWorkflow(ctx workflow.Context) error {
    resp, err := http.Get("https://api.example.com/data") // НИКОГДА так
    ...
}

// ✅ ПРАВИЛЬНО — всё через activity
func MyWorkflow(ctx workflow.Context) error {
    var result APIResult
    workflow.ExecuteActivity(ctx, FetchAPIActivity).Get(ctx, &result)
    ...
}
```

### Отсутствие heartbeat в долгих activities

```go
// ❌ НЕПРАВИЛЬНО — Temporal решит, что activity зависла, и запустит retry
func LongProcessingActivity(ctx context.Context) error {
    for i := 0; i < 1000000; i++ {
        process(i) // долгий цикл без heartbeat
    }
    return nil
}

// ✅ ПРАВИЛЬНО — heartbeat позволяет отслеживать прогресс и прерывать
func LongProcessingActivity(ctx context.Context) error {
    for i := 0; i < 1000000; i++ {
        if i%1000 == 0 {
            activity.RecordHeartbeat(ctx, i) // прогресс
            if ctx.Err() != nil {
                return ctx.Err() // корректная отмена
            }
        }
        process(i)
    }
    return nil
}
```

### Неправильное использование контекстов

```go
// ❌ НЕПРАВИЛЬНО — workflow.Context нельзя передавать в activity
func MyWorkflow(ctx workflow.Context) error {
    return doHTTP(ctx) // workflow.Context не совместим с net/http и т.д.
}

// ✅ ПРАВИЛЬНО — activity получает context.Context автоматически
func MyActivity(ctx context.Context) error {
    return doHTTP(ctx) // стандартный context.Context
}
```

### Дублирование workflow при перезапуске

```go
// ❌ НЕПРАВИЛЬНО — без IDReusePolicy возможно дублирование при retry клиента
c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
    ID:        "order-123",
    TaskQueue: "orders",
}, OrderWorkflow, input)

// ✅ ПРАВИЛЬНО — явная политика идемпотентности
c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
    ID:                    "order-123",
    TaskQueue:             "orders",
    WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
}, OrderWorkflow, input)
```

### Graceful shutdown — не дождались завершения

```go
// ❌ НЕПРАВИЛЬНО — os.Exit прерывает in-flight activities
signal.Notify(quit, syscall.SIGTERM)
<-quit
os.Exit(0) // kill -9 для воркера

// ✅ ПРАВИЛЬНО — w.Stop() дожидается завершения текущих задач
signal.Notify(quit, syscall.SIGTERM, syscall.SIGINT)
<-quit
w.Stop() // блокирует до завершения текущих workflow/activity tasks
```

### Размер payload

```
Temporal ограничивает payload: 4 MiB по умолчанию.
Передавать большие данные через: S3 / GCS / Blob Storage.
В workflow/activity передавать только идентификатор (ключ/URL).
```

### Версионирование workflow при изменении логики

```go
// При изменении детерминированной логики workflow используйте GetVersion
v := workflow.GetVersion(ctx, "add-validation-step", workflow.DefaultVersion, 1)
if v == 1 {
    // новая логика для новых workflow
    workflow.ExecuteActivity(ctx, ValidateActivity, input).Get(ctx, nil)
}
// старые workflow продолжают выполняться по старой логике
```

---

*Версия документа: 1.0.0 | Go 1.21+ | Temporal SDK v1.29+ | Дата: 2026-04-17*
