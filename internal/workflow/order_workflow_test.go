package workflow_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/your-org/temporal-example/internal/activity"
	"github.com/your-org/temporal-example/internal/workflow"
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

// Test_Success — золотой путь: все шаги успешны.
func (s *OrderWorkflowTestSuite) Test_Success() {
	input := workflow.OrderInput{
		OrderID:    "order-001",
		CustomerID: "cust-001",
		Amount:     1000,
		Currency:   "RUB",
	}

	s.env.OnActivity(activity.ValidateOrderActivity, mock.Anything, input.OrderID, input.Amount).
		Return(activity.ValidationResult{Valid: true}, nil)

	s.env.OnActivity(activity.ReserveInventoryActivity, mock.Anything, input.OrderID).
		Return(activity.ReserveResult{ReservationID: "rsv-001"}, nil)

	s.env.OnActivity(activity.ProcessPaymentActivity, mock.Anything,
		activity.PaymentInput{OrderID: input.OrderID, CustomerID: input.CustomerID, Amount: input.Amount, Currency: input.Currency}).
		Return(activity.PaymentResult{TransactionID: "tx-001"}, nil)

	s.env.OnActivity(activity.SendNotificationActivity, mock.Anything,
		activity.NotificationInput{CustomerID: input.CustomerID, OrderID: input.OrderID, TransactionID: "tx-001"}).
		Return(nil)

	s.env.ExecuteWorkflow(workflow.OrderWorkflow, input)

	s.True(s.env.IsWorkflowCompleted())
	s.NoError(s.env.GetWorkflowError())

	var result workflow.OrderResult
	s.NoError(s.env.GetWorkflowResult(&result))
	s.Equal("tx-001", result.TransactionID)
	s.Equal("completed", result.Status)
}

// Test_InvalidOrder — заказ не прошёл валидацию, workflow завершается с non-retryable ошибкой.
func (s *OrderWorkflowTestSuite) Test_InvalidOrder() {
	input := workflow.OrderInput{OrderID: "order-002", Amount: -100}

	s.env.OnActivity(activity.ValidateOrderActivity, mock.Anything, input.OrderID, input.Amount).
		Return(activity.ValidationResult{Valid: false, Reason: "invalid amount: -100"}, nil)

	s.env.ExecuteWorkflow(workflow.OrderWorkflow, input)

	s.True(s.env.IsWorkflowCompleted())
	err := s.env.GetWorkflowError()
	s.Error(err)

	var appErr *temporal.ApplicationError
	s.True(errors.As(err, &appErr))
	s.Equal("InvalidOrderError", appErr.Type())
}

// Test_PaymentRetries — первые 2 попытки payment падают, 3-я успешна.
func (s *OrderWorkflowTestSuite) Test_PaymentRetries() {
	input := workflow.OrderInput{
		OrderID:    "order-003",
		CustomerID: "cust-003",
		Amount:     500,
		Currency:   "RUB",
	}

	s.env.OnActivity(activity.ValidateOrderActivity, mock.Anything, mock.Anything, mock.Anything).
		Return(activity.ValidationResult{Valid: true}, nil)

	s.env.OnActivity(activity.ReserveInventoryActivity, mock.Anything, mock.Anything).
		Return(activity.ReserveResult{ReservationID: "rsv-003"}, nil)

	callCount := 0
	s.env.OnActivity(activity.ProcessPaymentActivity, mock.Anything, mock.Anything).
		Return(func(_ interface{}, _ activity.PaymentInput) (activity.PaymentResult, error) {
			callCount++
			if callCount < 3 {
				return activity.PaymentResult{}, errors.New("transient gateway error")
			}
			return activity.PaymentResult{TransactionID: "tx-003"}, nil
		})

	s.env.OnActivity(activity.SendNotificationActivity, mock.Anything, mock.Anything).
		Return(nil)

	s.env.ExecuteWorkflow(workflow.OrderWorkflow, input)

	s.True(s.env.IsWorkflowCompleted())
	s.NoError(s.env.GetWorkflowError())
	s.Equal(3, callCount)
}

// Test_PaymentFails_InventoryReleased — при ошибке оплаты резервирование компенсируется.
func (s *OrderWorkflowTestSuite) Test_PaymentFails_InventoryReleased() {
	input := workflow.OrderInput{
		OrderID:    "order-004",
		CustomerID: "cust-004",
		Amount:     5_000_001, // превышает лимит — InsufficientFunds
		Currency:   "RUB",
	}

	s.env.OnActivity(activity.ValidateOrderActivity, mock.Anything, mock.Anything, mock.Anything).
		Return(activity.ValidationResult{Valid: true}, nil)

	s.env.OnActivity(activity.ReserveInventoryActivity, mock.Anything, mock.Anything).
		Return(activity.ReserveResult{ReservationID: "rsv-004"}, nil)

	s.env.OnActivity(activity.ProcessPaymentActivity, mock.Anything, mock.Anything).
		Return(activity.PaymentResult{}, temporal.NewNonRetryableApplicationError(
			"insufficient funds", "InsufficientFundsError", nil,
		))

	// Компенсирующая транзакция должна быть вызвана.
	s.env.OnActivity(activity.ReleaseInventoryActivity, mock.Anything, "rsv-004").
		Return(nil).Once()

	s.env.ExecuteWorkflow(workflow.OrderWorkflow, input)

	s.True(s.env.IsWorkflowCompleted())
	s.Error(s.env.GetWorkflowError())
}

// Test_NotificationFails_OrderStillCompletes — ошибка уведомления не роняет заказ.
func (s *OrderWorkflowTestSuite) Test_NotificationFails_OrderStillCompletes() {
	input := workflow.OrderInput{
		OrderID:    "order-005",
		CustomerID: "cust-005",
		Amount:     200,
		Currency:   "RUB",
	}

	s.env.OnActivity(activity.ValidateOrderActivity, mock.Anything, mock.Anything, mock.Anything).
		Return(activity.ValidationResult{Valid: true}, nil)

	s.env.OnActivity(activity.ReserveInventoryActivity, mock.Anything, mock.Anything).
		Return(activity.ReserveResult{ReservationID: "rsv-005"}, nil)

	s.env.OnActivity(activity.ProcessPaymentActivity, mock.Anything, mock.Anything).
		Return(activity.PaymentResult{TransactionID: "tx-005"}, nil)

	// Уведомление не работает — workflow всё равно завершается успешно.
	s.env.OnActivity(activity.SendNotificationActivity, mock.Anything, mock.Anything).
		Return(errors.New("notification service unavailable"))

	s.env.ExecuteWorkflow(workflow.OrderWorkflow, input)

	s.True(s.env.IsWorkflowCompleted())
	s.NoError(s.env.GetWorkflowError()) // success, несмотря на ошибку нотификации

	var result workflow.OrderResult
	s.NoError(s.env.GetWorkflowResult(&result))
	s.Equal("completed", result.Status)
}

func TestOrderWorkflowSuite(t *testing.T) {
	suite.Run(t, new(OrderWorkflowTestSuite))
}
