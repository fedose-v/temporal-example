package main

import (
	"os"
	"os/signal"
	"syscall"

	"go.temporal.io/sdk/worker"
	"go.uber.org/zap"

	"github.com/your-org/temporal-example/internal/activity"
	inttemporal "github.com/your-org/temporal-example/internal/temporal"
	"github.com/your-org/temporal-example/internal/workflow"
)

func main() {
	logger, err := zap.NewProduction()
	if err != nil {
		panic(err)
	}
	defer logger.Sync() //nolint:errcheck

	cfg := inttemporal.ConfigFromEnv()
	logger.Info("connecting to temporal", zap.String("host", cfg.HostPort), zap.String("namespace", cfg.Namespace))

	c, err := inttemporal.NewClient(cfg)
	if err != nil {
		logger.Fatal("temporal client init failed", zap.Error(err))
	}
	defer c.Close()

	w := worker.New(c, inttemporal.TaskQueueCritical, worker.Options{
		MaxConcurrentActivityExecutionSize:     10,
		MaxConcurrentWorkflowTaskExecutionSize: 10,
	})

	// Регистрация workflow и activities.
	w.RegisterWorkflow(workflow.OrderWorkflow)
	w.RegisterActivity(activity.ValidateOrderActivity)
	w.RegisterActivity(activity.ReserveInventoryActivity)
	w.RegisterActivity(activity.ReleaseInventoryActivity)
	w.RegisterActivity(activity.ProcessPaymentActivity)
	w.RegisterActivity(activity.SendNotificationActivity)

	if err := w.Start(); err != nil {
		logger.Fatal("worker start failed", zap.Error(err))
	}
	logger.Info("worker started", zap.String("taskQueue", inttemporal.TaskQueueCritical))

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGTERM, syscall.SIGINT)
	<-quit

	logger.Info("shutting down worker, waiting for in-flight tasks...")
	// Stop блокирует до завершения текущих workflow/activity task.
	w.Stop()
	logger.Info("worker stopped cleanly")
}
