package temporal

import (
	"go.temporal.io/sdk/log"
	"go.uber.org/zap"
)

type zapAdapter struct {
	logger *zap.SugaredLogger
}

// NewZapLogger оборачивает *zap.Logger в интерфейс log.Logger Temporal SDK.
func NewZapLogger(z *zap.Logger) log.Logger {
	return &zapAdapter{logger: z.Sugar()}
}

func (a *zapAdapter) Debug(msg string, keyvals ...interface{}) {
	a.logger.Debugw(msg, keyvals...)
}

func (a *zapAdapter) Info(msg string, keyvals ...interface{}) {
	a.logger.Infow(msg, keyvals...)
}

func (a *zapAdapter) Warn(msg string, keyvals ...interface{}) {
	a.logger.Warnw(msg, keyvals...)
}

func (a *zapAdapter) Error(msg string, keyvals ...interface{}) {
	a.logger.Errorw(msg, keyvals...)
}
