package logging

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"

	"endobit.io/clog"
	"endobit.io/clog/ansi"
	"github.com/cyrusaf/ctxlog"
	"gopkg.in/natefinch/lumberjack.v2"
)

type LoggerConfig struct {
	Filename   string
	MaxSize    int
	MaxAge     int
	MaxBackups int
	Debug      bool
}

func getLogWriter(cfg LoggerConfig) io.Writer {
	logWriters := make([]io.Writer, 0)
	logWriters = append(logWriters, os.Stdout)

	if cfg.Filename != "" {
		lj := lumberjack.Logger{
			Filename:   cfg.Filename,
			MaxSize:    cfg.MaxSize,
			MaxAge:     cfg.MaxAge,
			MaxBackups: cfg.MaxBackups,
		}
		logWriters = append(logWriters, &lj)
	}
	writer := io.MultiWriter(logWriters...)
	return writer
}

type servicePrefixHandler struct {
	inner   slog.Handler
	colorer ansi.Colorer
}

func newServicePrefixHandler(inner slog.Handler) slog.Handler {
	return &servicePrefixHandler{inner: inner, colorer: ansi.NewColorer()}
}

func (h *servicePrefixHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h *servicePrefixHandler) Handle(ctx context.Context, rec slog.Record) error {
	var service string
	stripped := slog.NewRecord(rec.Time, rec.Level, rec.Message, rec.PC)
	rec.Attrs(func(a slog.Attr) bool {
		if a.Key == "service" {
			service = a.Value.String()
			return true
		}
		stripped.AddAttrs(a)
		return true
	})
	if service != "" {
		stripped.Message = fmt.Sprintf("%s %s", h.colorer.Color("["+service+"]", ansi.Cyan), stripped.Message)
	}
	return h.inner.Handle(ctx, stripped)
}

func (h *servicePrefixHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &servicePrefixHandler{inner: h.inner.WithAttrs(attrs), colorer: h.colorer}
}

func (h *servicePrefixHandler) WithGroup(name string) slog.Handler {
	return &servicePrefixHandler{inner: h.inner.WithGroup(name), colorer: h.colorer}
}

func SetupLogger(cfg LoggerConfig) *slog.Logger {
	writer := getLogWriter(cfg)

	level := slog.LevelInfo
	if cfg.Debug {
		level = slog.LevelDebug
	}

	handler := ctxlog.NewHandler(newServicePrefixHandler(clog.HandlerOptions{
		Level: level,
	}.NewHandler(writer)))

	logger := slog.New(handler)
	hostname, err := os.Hostname()
	if err != nil {
		logger.With("error", err).Error("failed to get hostname")
		hostname = ""
	}
	logger = logger.With(slog.String("host", hostname))

	slog.SetDefault(logger)
	return logger
}
