package activity

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
)

// --- Типы входных/выходных данных ---

type ValidationResult struct {
	Valid  bool
	Reason string
}

type ReserveResult struct {
	ReservationID string
}

type PaymentInput struct {
	OrderID    string
	CustomerID string
	Amount     int64
	Currency   string
}

type PaymentResult struct {
	TransactionID string
	ProcessedAt   time.Time
}

type NotificationInput struct {
	CustomerID    string
	OrderID       string
	TransactionID string
}

// --- Activities ---

// ValidateOrderActivity проверяет корректность заказа перед обработкой.
func ValidateOrderActivity(ctx context.Context, orderID string, amount int64) (ValidationResult, error) {
	logger := activity.GetLogger(ctx)
	logger.Info("validating order", "orderID", orderID, "amount", amount)

	if orderID == "" {
		return ValidationResult{Valid: false, Reason: "empty orderID"}, nil
	}
	if amount <= 0 {
		return ValidationResult{Valid: false, Reason: fmt.Sprintf("invalid amount: %d", amount)}, nil
	}
	if amount > 10_000_000 { // 100 000.00 в копейках
		return ValidationResult{Valid: false, Reason: "amount exceeds limit"}, nil
	}

	return ValidationResult{Valid: true}, nil
}

// ReserveInventoryActivity резервирует товар на складе.
// Долгая операция — использует heartbeat.
func ReserveInventoryActivity(ctx context.Context, orderID string) (ReserveResult, error) {
	logger := activity.GetLogger(ctx)
	logger.Info("reserving inventory", "orderID", orderID)

	activity.RecordHeartbeat(ctx, "checking stock")

	// Симуляция обращения к inventory service.
	select {
	case <-ctx.Done():
		return ReserveResult{}, ctx.Err()
	case <-time.After(100 * time.Millisecond):
	}

	activity.RecordHeartbeat(ctx, "stock reserved")

	// Симуляция случайной ошибки out-of-stock (5% вероятность).
	if rand.Intn(20) == 0 { //nolint:gosec
		return ReserveResult{}, temporal.NewNonRetryableApplicationError(
			"item out of stock", "OutOfStockError", nil,
		)
	}

	reservationID := fmt.Sprintf("rsv-%s-%d", orderID, time.Now().UnixNano())
	logger.Info("inventory reserved", "reservationID", reservationID)
	return ReserveResult{ReservationID: reservationID}, nil
}

// ReleaseInventoryActivity компенсирующая транзакция — снимает резервирование.
func ReleaseInventoryActivity(ctx context.Context, reservationID string) error {
	logger := activity.GetLogger(ctx)
	logger.Info("releasing inventory reservation", "reservationID", reservationID)

	// Симуляция обращения к inventory service.
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(50 * time.Millisecond):
	}

	logger.Info("reservation released", "reservationID", reservationID)
	return nil
}

// ProcessPaymentActivity выполняет списание через платёжный шлюз.
// Самая критичная activity — heartbeat обязателен.
func ProcessPaymentActivity(ctx context.Context, input PaymentInput) (PaymentResult, error) {
	logger := activity.GetLogger(ctx)
	logger.Info("processing payment", "orderID", input.OrderID, "amount", input.Amount)

	activity.RecordHeartbeat(ctx, "initiating payment")

	// Симуляция проверки баланса.
	select {
	case <-ctx.Done():
		return PaymentResult{}, ctx.Err()
	case <-time.After(150 * time.Millisecond):
	}

	if input.Amount > 5_000_000 {
		return PaymentResult{}, temporal.NewNonRetryableApplicationError(
			"insufficient funds", "InsufficientFundsError", nil,
		)
	}

	activity.RecordHeartbeat(ctx, "charging card")

	// Симуляция списания.
	select {
	case <-ctx.Done():
		return PaymentResult{}, ctx.Err()
	case <-time.After(200 * time.Millisecond):
	}

	txID := fmt.Sprintf("tx-%s-%d", input.OrderID, time.Now().UnixNano())
	activity.RecordHeartbeat(ctx, "payment complete")

	result := PaymentResult{
		TransactionID: txID,
		ProcessedAt:   time.Now(),
	}
	logger.Info("payment processed", "txID", txID)
	return result, nil
}

// SendNotificationActivity отправляет уведомление клиенту (email/push/SMS).
func SendNotificationActivity(ctx context.Context, input NotificationInput) error {
	logger := activity.GetLogger(ctx)
	logger.Info("sending notification",
		"customerID", input.CustomerID,
		"orderID", input.OrderID,
		"txID", input.TransactionID,
	)

	// Симуляция отправки через notification service.
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(50 * time.Millisecond):
	}

	logger.Info("notification sent", "customerID", input.CustomerID)
	return nil
}
