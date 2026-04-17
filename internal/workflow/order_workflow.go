package workflow

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/your-org/temporal-example/internal/activity"
)

// OrderInput — входные данные workflow. Не содержит PII напрямую (только ID).
type OrderInput struct {
	OrderID    string
	CustomerID string
	// Amount в минимальных единицах валюты (копейки / центы).
	Amount   int64
	Currency string
}

type OrderResult struct {
	TransactionID string
	Status        string
}

// OrderWorkflow — детерминированный оркестратор заказа.
//
// Правила детерминизма:
//   - Никаких time.Now(), rand, http, os.* вызовов здесь.
//   - Все side-effects через workflow.ExecuteActivity.
//   - workflow.Sleep вместо time.Sleep.
func OrderWorkflow(ctx workflow.Context, input OrderInput) (OrderResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("order workflow started", "orderID", input.OrderID, "amount", input.Amount)

	ctx = withDefaultActivityOptions(ctx)

	// Шаг 1: Валидация заказа.
	var validationResult activity.ValidationResult
	if err := workflow.ExecuteActivity(ctx, activity.ValidateOrderActivity, input.OrderID, input.Amount).
		Get(ctx, &validationResult); err != nil {
		return OrderResult{}, fmt.Errorf("validation failed: %w", err)
	}
	if !validationResult.Valid {
		return OrderResult{}, temporal.NewNonRetryableApplicationError(
			validationResult.Reason, "InvalidOrderError", nil,
		)
	}

	// Шаг 2: Резервирование товара.
	reserveCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 15 * time.Second,
		HeartbeatTimeout:    5 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 3,
			NonRetryableErrorTypes: []string{
				"OutOfStockError",
			},
		},
	})
	var reserveResult activity.ReserveResult
	if err := workflow.ExecuteActivity(reserveCtx, activity.ReserveInventoryActivity, input.OrderID).
		Get(ctx, &reserveResult); err != nil {
		return OrderResult{}, fmt.Errorf("reserve failed: %w", err)
	}

	// Шаг 3: Списание оплаты.
	// При ошибке после резервирования — компенсирующая транзакция.
	paymentInput := activity.PaymentInput{
		OrderID:    input.OrderID,
		CustomerID: input.CustomerID,
		Amount:     input.Amount,
		Currency:   input.Currency,
	}
	var paymentResult activity.PaymentResult
	if err := workflow.ExecuteActivity(ctx, activity.ProcessPaymentActivity, paymentInput).
		Get(ctx, &paymentResult); err != nil {
		// Компенсация: отменить резервирование при неудаче оплаты.
		compensateCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			StartToCloseTimeout: 10 * time.Second,
			RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 5},
		})
		_ = workflow.ExecuteActivity(compensateCtx, activity.ReleaseInventoryActivity, reserveResult.ReservationID).
			Get(ctx, nil)
		return OrderResult{}, fmt.Errorf("payment failed: %w", err)
	}

	// Шаг 4: Небольшая пауза перед отправкой (например, anti-fraud hold).
	// workflow.Sleep — детерминированный таймер, не блокирует goroutine.
	if err := workflow.Sleep(ctx, 2*time.Second); err != nil {
		return OrderResult{}, err
	}

	// Шаг 5: Отправка уведомления (best-effort, не блокирует успех заказа).
	notifyCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 3,
		},
	})
	notifyInput := activity.NotificationInput{
		CustomerID:    input.CustomerID,
		OrderID:       input.OrderID,
		TransactionID: paymentResult.TransactionID,
	}
	if err := workflow.ExecuteActivity(notifyCtx, activity.SendNotificationActivity, notifyInput).
		Get(ctx, nil); err != nil {
		// Уведомление не критично — логируем, не падаем.
		logger.Warn("notification failed, order still complete", "error", err)
	}

	result := OrderResult{
		TransactionID: paymentResult.TransactionID,
		Status:        "completed",
	}
	logger.Info("order workflow completed", "orderID", input.OrderID, "txID", result.TransactionID)
	return result, nil
}

// withDefaultActivityOptions устанавливает дефолтные опции для всех activities в workflow.
func withDefaultActivityOptions(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		HeartbeatTimeout:    10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    30 * time.Second,
			MaximumAttempts:    5,
			NonRetryableErrorTypes: []string{
				"InvalidInputError",
				"InsufficientFundsError",
				"InvalidOrderError",
			},
		},
	})
}
