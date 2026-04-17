package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	"github.com/your-org/temporal-example/internal/api"
	"github.com/your-org/temporal-example/internal/flags"
	"github.com/your-org/temporal-example/internal/service"
	inttemporal "github.com/your-org/temporal-example/internal/temporal"
)

func main() {
	logger, err := zap.NewProduction()
	if err != nil {
		panic(err)
	}
	defer logger.Sync() //nolint:errcheck

	cfg := inttemporal.ConfigFromEnv()
	c, err := inttemporal.NewClient(cfg)
	if err != nil {
		logger.Fatal("temporal client", zap.Error(err))
	}
	defer c.Close()

	// Feature-flags: по умолчанию Temporal включён.
	// В продакшене заменить на LaunchDarkly / Unleash.
	ff := flags.NewInMemoryFlags()
	ff.Set("temporal-order-processing", true)

	orderService := service.NewOrderService(c, &noopLegacyQueue{}, ff)

	r := gin.New()
	r.Use(gin.Recovery())

	handler := api.NewHandler(orderService)
	handler.RegisterRoutes(r)

	addr := os.Getenv("API_ADDR")
	if addr == "" {
		addr = ":8081"
	}

	srv := &http.Server{
		Addr:         addr,
		Handler:      r,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 30 * time.Second,
	}

	go func() {
		logger.Info("API server starting", zap.String("addr", addr))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatal("server error", zap.Error(err))
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGTERM, syscall.SIGINT)
	<-quit

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("server shutdown error", zap.Error(err))
	}
	logger.Info("API server stopped")
}

// noopLegacyQueue — заглушка legacy очереди (для примера).
// В реальном проекте здесь asynq.Client / gocron / etc.
type noopLegacyQueue struct{}

func (q *noopLegacyQueue) Enqueue(_ context.Context, order service.Order) error {
	return nil
}
