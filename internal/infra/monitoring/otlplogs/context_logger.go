package otlplogs

import (
	"context"
	"io"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

// otelContextField is consumed by otelzap and never written to the console.
const otelContextField = "_ledger_otel_context"

type contextLogger struct {
	logging.Logger

	sugar *zap.SugaredLogger
	ctx   context.Context
}

func newContextLogger(sugar *zap.SugaredLogger) logging.Logger {
	return &contextLogger{Logger: logging.NewZap(sugar), sugar: sugar}
}

func (l *contextLogger) WithContext(ctx context.Context) logging.Logger {
	return &contextLogger{Logger: l.Logger, sugar: l.sugar, ctx: ctx}
}

func (l *contextLogger) WithField(key string, value any) logging.Logger {
	sugar := l.sugar.With(key, value)

	return &contextLogger{Logger: logging.NewZap(sugar), sugar: sugar, ctx: l.ctx}
}

func (l *contextLogger) WithFields(fields map[string]any) logging.Logger {
	kvs := make([]any, 0, len(fields)*2)
	for key, value := range fields {
		kvs = append(kvs, key, value)
	}

	sugar := l.sugar.With(kvs...)

	return &contextLogger{Logger: logging.NewZap(sugar), sugar: sugar, ctx: l.ctx}
}

func (l *contextLogger) atWrite() logging.Logger {
	if l.ctx == nil {
		return l.Logger
	}

	return logging.NewZap(l.sugar.With(zap.Any(otelContextField, l.ctx)))
}

func (l *contextLogger) Tracef(format string, args ...any) { l.atWrite().Tracef(format, args...) }
func (l *contextLogger) Debugf(format string, args ...any) { l.atWrite().Debugf(format, args...) }
func (l *contextLogger) Infof(format string, args ...any)  { l.atWrite().Infof(format, args...) }
func (l *contextLogger) Errorf(format string, args ...any) { l.atWrite().Errorf(format, args...) }
func (l *contextLogger) Trace(args ...any)                 { l.atWrite().Trace(args...) }
func (l *contextLogger) Debug(args ...any)                 { l.atWrite().Debug(args...) }
func (l *contextLogger) Info(args ...any)                  { l.atWrite().Info(args...) }
func (l *contextLogger) Error(args ...any)                 { l.atWrite().Error(args...) }

// Writer must use the context-enriched logger for records emitted by adapters.
func (l *contextLogger) Writer() io.Writer { return l.atWrite().Writer() }

// Zap preserves the underlying logger capability used by the WAL adapter.
func (l *contextLogger) Zap() *zap.Logger {
	if l.ctx != nil {
		return l.sugar.With(zap.Any(otelContextField, l.ctx)).Desugar()
	}

	return l.sugar.Desugar()
}

// consoleContextCore removes the context field from the console branch of the
// tee. The OTLP branch still receives the original field and uses its span.
type consoleContextCore struct{ zapcore.Core }

func (c consoleContextCore) With(fields []zapcore.Field) zapcore.Core {
	return consoleContextCore{Core: c.Core.With(withoutContext(fields))}
}

func (c consoleContextCore) Check(entry zapcore.Entry, checked *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if c.Enabled(entry.Level) {
		return checked.AddCore(entry, c)
	}

	return checked
}

func (c consoleContextCore) Write(entry zapcore.Entry, fields []zapcore.Field) error {
	return c.Core.Write(entry, withoutContext(fields))
}

func withoutContext(fields []zapcore.Field) []zapcore.Field {
	for i, field := range fields {
		if field.Key != otelContextField {
			continue
		}
		filtered := make([]zapcore.Field, 0, len(fields)-1)
		filtered = append(filtered, fields[:i]...)
		for _, remaining := range fields[i+1:] {
			if remaining.Key != otelContextField {
				filtered = append(filtered, remaining)
			}
		}

		return filtered
	}

	return fields
}
