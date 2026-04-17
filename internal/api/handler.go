package api

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/your-org/temporal-example/internal/service"
)

type Handler struct {
	orders *service.OrderService
}

func NewHandler(orders *service.OrderService) *Handler {
	return &Handler{orders: orders}
}

func (h *Handler) RegisterRoutes(r *gin.Engine) {
	v1 := r.Group("/api/v1")
	{
		v1.POST("/orders", h.CreateOrder)
		v1.GET("/orders/:id/status", h.GetOrderStatus)
	}
}

type createOrderRequest struct {
	CustomerID string `json:"customer_id" binding:"required"`
	Amount     int64  `json:"amount" binding:"required,gt=0"`
	Currency   string `json:"currency" binding:"required,len=3"`
}

func (h *Handler) CreateOrder(c *gin.Context) {
	var req createOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	order := service.Order{
		ID:         uuid.New().String(),
		CustomerID: req.CustomerID,
		Amount:     req.Amount,
		Currency:   req.Currency,
	}

	workflowID, err := h.orders.ProcessOrder(c.Request.Context(), order)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusAccepted, gin.H{
		"order_id":    order.ID,
		"workflow_id": workflowID,
		"status":      "processing",
	})
}

func (h *Handler) GetOrderStatus(c *gin.Context) {
	orderID := c.Param("id")

	status, err := h.orders.GetOrderStatus(c.Request.Context(), orderID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"order_id": orderID,
		"status":   status,
	})
}
