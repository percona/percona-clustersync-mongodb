// Package log provides logging utilities for the PCSM application.
package log

import (
	"context"
	"io"
	"time"

	"github.com/rs/zerolog"
)

const TimeFieldFormat = "2006-01-02T15:04:05.000Z07:00"

// InitGlobals initializes the logger with the specified level and settings.
//   - level: the log level (e.g., debug, info, warn, error).
//   - json: if true, output logs in JSON format with disabled color.
//   - noColor: if true, disable color in the console output.
//   - output: the output writer (os.Stdout for server, os.Stderr for client commands).
func InitGlobals(level zerolog.Level, json, noColor bool, output io.Writer) *zerolog.Logger {
	zerolog.TimeFieldFormat = TimeFieldFormat
	zerolog.TimestampFunc = func() time.Time { return time.Now().UTC() }
	zerolog.DurationFieldUnit = time.Second
	zerolog.DurationFieldInteger = false

	logWriter := output
	if !json {
		logWriter = zerolog.NewConsoleWriter(func(w *zerolog.ConsoleWriter) {
			w.Out = output
			w.NoColor = noColor
			w.TimeFormat = TimeFieldFormat
			w.TimeLocation = time.UTC
		})
	}

	l := zerolog.New(logWriter).Level(level).With().Timestamp().Logger()
	zerolog.DefaultContextLogger = &l

	return &l
}

// AttrFn defines a function type for setting log attributes.
type AttrFn func(l zerolog.Context) zerolog.Context

func Elapsed(dur time.Duration) AttrFn {
	return func(l zerolog.Context) zerolog.Context {
		return l.Dur("elapsed_secs", dur.Round(time.Millisecond))
	}
}

// Op sets the operation attribute.
func Op(op string) AttrFn {
	return func(l zerolog.Context) zerolog.Context {
		return l.Str("op", op)
	}
}

// NS sets the namespace attribute.
func NS(database, collection string) AttrFn {
	return func(l zerolog.Context) zerolog.Context {
		if collection == "" {
			return l.Str("ns", database)
		}

		return l.Str("ns", database+"."+collection)
	}
}

// TargetNS sets the target namespace attribute: the namespace an operation
// addresses on the target when it differs from the source namespace in "ns".
func TargetNS(database, collection string) AttrFn {
	return func(l zerolog.Context) zerolog.Context {
		if collection == "" {
			return l.Str("targetNs", database)
		}

		return l.Str("targetNs", database+"."+collection)
	}
}

// OpTime sets the operation time attribute.
func OpTime(t, i uint32) AttrFn {
	return func(l zerolog.Context) zerolog.Context {
		return l.Uints32("op_ts", []uint32{t, i})
	}
}

func Size(bytes uint64) AttrFn {
	return func(l zerolog.Context) zerolog.Context {
		return l.Uint64("size_bytes", bytes)
	}
}

func Count(count int64) AttrFn {
	return func(l zerolog.Context) zerolog.Context {
		return l.Int64("count", count)
	}
}

func Int64(key string, val int64) AttrFn {
	return func(l zerolog.Context) zerolog.Context {
		return l.Int64(key, val)
	}
}

func String(key, val string) AttrFn {
	return func(l zerolog.Context) zerolog.Context {
		return l.Str(key, val)
	}
}

// New creates a scoped Logger from the process default.
// Use Ctx when the caller's context fields must be inherited.
func New(scope string) Logger {
	base := zerolog.DefaultContextLogger
	if base == nil {
		nop := zerolog.Nop()
		base = &nop
	}

	log := base.With().Logger()
	log.UpdateContext(func(logContext zerolog.Context) zerolog.Context {
		return logContext.Str("s", scope) // replace "s". (With() adds one more "s" to JSON)
	})

	return Logger{&log}
}

// Logger wraps a zerolog.Logger to provide additional functionality.
type Logger struct {
	zl *zerolog.Logger
}

// Ctx returns a Logger from the context.
//
//go:inline
func Ctx(ctx context.Context) Logger {
	return Logger{zerolog.Ctx(ctx)}
}

// WithContext returns a new context with the Logger.
//
//go:inline
func (l Logger) WithContext(ctx context.Context) context.Context {
	return l.zl.WithContext(ctx)
}

// With returns a new Logger with the specified attributes.
//
//go:inline
func (l Logger) With(opts ...AttrFn) Logger {
	c := l.zl.With()
	for _, opt := range opts {
		c = opt(c)
	}

	zl := c.Logger()

	return Logger{&zl}
}

//go:inline
func (l Logger) Unwrap() *zerolog.Logger {
	return l.zl
}

// Trace logs a trace level message.
//
//go:inline
func (l Logger) Trace(msg string) {
	l.zl.Trace().Msg(msg)
}

// Tracef logs a formatted trace level message.
//
//go:inline
func (l Logger) Tracef(msg string, args ...any) {
	l.zl.Trace().Msgf(msg, args...)
}

// Debug logs a debug level message.
//
//go:inline
func (l Logger) Debug(msg string) {
	l.zl.Debug().Msg(msg)
}

// Debugf logs a formatted debug level message.
//
//go:inline
func (l Logger) Debugf(msg string, args ...any) {
	l.zl.Debug().Msgf(msg, args...)
}

// Info logs an info level message.
//
//go:inline
func (l Logger) Info(msg string) {
	l.zl.Info().Msg(msg)
}

// Infof logs a formatted info level message.
//
//go:inline
func (l Logger) Infof(msg string, args ...any) {
	l.zl.Info().Msgf(msg, args...)
}

// Warn logs a warning level message.
//
//go:inline
func (l Logger) Warn(msg string) {
	l.zl.Warn().Msg(msg)
}

// Warnf logs a formatted warning level message.
//
//go:inline
func (l Logger) Warnf(msg string, args ...any) {
	l.zl.Warn().Msgf(msg, args...)
}

// Error logs an error level message with an error.
//
//go:inline
func (l Logger) Error(err error, msg string) {
	l.zl.Error().Err(err).Msg(msg)
}

// Errorf logs a formatted error level message with an error.
//
//go:inline
func (l Logger) Errorf(err error, msg string, args ...any) {
	l.zl.Error().Err(err).Msgf(msg, args...)
}
