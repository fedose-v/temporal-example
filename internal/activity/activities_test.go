package activity_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"

	"github.com/your-org/temporal-example/internal/activity"
)

func TestValidateOrderActivity(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestActivityEnvironment()
	env.RegisterActivity(activity.ValidateOrderActivity)

	tests := []struct {
		name     string
		orderID  string
		amount   int64
		wantOK   bool
		wantText string
	}{
		{"valid order", "order-1", 1000, true, ""},
		{"empty orderID", "", 1000, false, "empty orderID"},
		{"zero amount", "order-2", 0, false, "invalid amount: 0"},
		{"negative amount", "order-3", -1, false, "invalid amount: -1"},
		{"exceeds limit", "order-4", 10_000_001, false, "amount exceeds limit"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			val, err := env.ExecuteActivity(activity.ValidateOrderActivity, tt.orderID, tt.amount)
			require.NoError(t, err)

			var result activity.ValidationResult
			require.NoError(t, val.Get(&result))
			assert.Equal(t, tt.wantOK, result.Valid)
			if tt.wantText != "" {
				assert.Equal(t, tt.wantText, result.Reason)
			}
		})
	}
}

func TestSendNotificationActivity(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestActivityEnvironment()
	env.RegisterActivity(activity.SendNotificationActivity)

	val, err := env.ExecuteActivity(activity.SendNotificationActivity, activity.NotificationInput{
		CustomerID:    "cust-1",
		OrderID:       "order-1",
		TransactionID: "tx-1",
	})
	require.NoError(t, err)
	require.NoError(t, val.Get(nil))
}
