package logging

import (
	"context"
	"log/slog"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// benthosSlogHandler is a slog handler that converts logs passed to a slog.Logger into logs that
// can be passed to a Benthos logger instance.
type benthosSlogHandler struct {
	logger *service.Logger
	prefix string
}

// NewBenthosSlogger returns a new slog.Logger instance that forwards logs to the provided Benthos logger.
func NewBenthosSlogger(logger *service.Logger) *slog.Logger {
	return slog.New(&benthosSlogHandler{
		logger: logger,
		prefix: "",
	})
}

// Enabled implements [slog.Handler].
func (b *benthosSlogHandler) Enabled(context.Context, slog.Level) bool {
	return b.logger != nil
}

// Handle implements [slog.Handler].
func (b *benthosSlogHandler) Handle(c context.Context, r slog.Record) error {
	logger := b.logger

	if r.NumAttrs() > 0 {
		fields := make([]any, 0, r.NumAttrs()*2)

		r.Attrs(func(a slog.Attr) bool {
			fields = appendAttrs(fields, "", a)
			return true
		})

		if len(fields) > 0 {
			logger = logger.With(fields...)
		}
	}

	switch r.Level {
	case slog.LevelError:
		logger.Error(r.Message)
	case slog.LevelWarn:
		logger.Warn(r.Message)
	case slog.LevelInfo:
		logger.Info(r.Message)
	case slog.LevelDebug:
		logger.Debug(r.Message)
	default:
		logger.Trace(r.Message)
	}

	return nil
}

// WithAttrs implements [slog.Handler].
func (b *benthosSlogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return b
	}

	fields := make([]any, 0, len(attrs)*2)
	for _, v := range attrs {
		fields = appendAttrs(fields, b.prefix, v)
	}

	if len(fields) == 0 {
		return b
	}

	return &benthosSlogHandler{
		logger: b.logger.With(fields...),
		prefix: b.prefix,
	}
}

// WithGroup implements [slog.Handler].
func (b *benthosSlogHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return b
	}

	return &benthosSlogHandler{
		logger: b.logger,
		prefix: b.prefix + name + ".",
	}
}

func appendAttrs(fields []any, prefix string, a slog.Attr) []any {
	if a.Equal(slog.Attr{}) {
		return fields
	}

	value := a.Value.Resolve()
	if value.Kind() == slog.KindGroup {
		if a.Key != "" {
			prefix += a.Key + "."
		}

		for _, v := range value.Group() {
			fields = appendAttrs(fields, prefix, v)
		}

		return fields
	}

	return append(fields, a.Key, value.Any())
}
