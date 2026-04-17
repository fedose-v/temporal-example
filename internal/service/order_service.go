package service

import (
	"context"
	"fmt"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	temporalsdk "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	inttemporal "github.com/your-org/temporal-example/internal/temporal"
	"github.com/your-org/temporal-example/internal/workflow"
)

// FeatureFlags — минимальный интерфейс для feature-flag системы.
// Реализуется через LaunchDarkly / Unleash / собственную систему.
type FeatureFlags interface {
	IsEnabled(ctx context.Context, flag string) bool
}

// LegacyQueue — интерфейс для существующего механизма фоновых задач.
type LegacyQueue interface {
	Enqueue(ctx context.Context, order Order) error
}

type Order struct {
	ID         string
	CustomerID string
	Amount     int64
	Currency   string
}

type OrderService struct {
	temporalClient temporalsdk.Client
	legacyQueue    LegacyQueue
	flags          FeatureFlags
}

func NewOrderService(c temporalsdk.Client, legacy LegacyQueue, flags FeatureFlags) *OrderService {
	return &OrderService{
		temporalClient: c,
		legacyQueue:    legacy,
		flags:          flags,
	}
}

// ProcessOrder — точка переключения трафика между legacy и Temporal.
// Фаза 2-3 из README: dual-write через feature-flag.
func (s *OrderService) ProcessOrder(ctx context.Context, order Order) (string, error) {
	if s.flags.IsEnabled(ctx, "temporal-order-processing") {
		return s.startOrderWorkflow(ctx, order)
	}
	return "", s.legacyQueue.Enqueue(ctx, order)
}

func (s *OrderService) startOrderWorkflow(ctx context.Context, order Order) (string, error) {
	options := temporalsdk.StartWorkflowOptions{
		// Детерминированный ID — гарантирует идемпотентность при дублированных вызовах.
		ID:                       fmt.Sprintf("order-%s", order.ID),
		TaskQueue:                inttemporal.TaskQueueCritical,
		WorkflowExecutionTimeout: 24 * time.Hour,
		WorkflowRunTimeout:       1 * time.Hour,
		WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		RetryPolicy: &temporal.RetryPolicy{
			// Retry на уровне workflow не нужен — внутренняя логика retry в activities.
			MaximumAttempts: 1,
		},
	}

	input := workflow.OrderInput{
		OrderID:    order.ID,
		CustomerID: order.CustomerID,
		Amount:     order.Amount,
		Currency:   order.Currency,
	}

	run, err := s.temporalClient.ExecuteWorkflow(ctx, options, workflow.OrderWorkflow, input)
	if err != nil {
		return "", fmt.Errorf("start workflow: %w", err)
	}

	return run.GetID(), nil
}

// GetOrderStatus возвращает текущий статус workflow.
func (s *OrderService) GetOrderStatus(ctx context.Context, orderID string) (string, error) {
	workflowID := fmt.Sprintf("order-%s", orderID)
	resp, err := s.temporalClient.DescribeWorkflowExecution(ctx, workflowID, "")
	if err != nil {
		return "", fmt.Errorf("describe workflow: %w", err)
	}
	return resp.WorkflowExecutionInfo.Status.String(), nil
}
