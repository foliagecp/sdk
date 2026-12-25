package logger

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"runtime"
	"sync"
	"time"
)

// TODO: Test for quotes in docker logs

// LogLevel represents the severity of a log message
type LogLevel = slog.Level

const (
	// Not all Logging levels exist in slog, so we repeat some existing ones and add our own.
	// These are: DebugLevel, InfoLevel, WarnLevel, ErrorLevel.

	TraceLevel = LogLevel(-8)
	DebugLevel = LogLevel(-4)
	InfoLevel  = LogLevel(0)
	WarnLevel  = LogLevel(4)
	ErrorLevel = LogLevel(8)
	FatalLevel = LogLevel(12)
	PanicLevel = LogLevel(16)
)

var globalLogger = NewLogger(Options{Level: InfoLevel, ReportCaller: true})

// Logger wraps slog.Logger with additional functionality
type Logger struct {
	slogger      *slog.Logger
	levelVar     *slog.LevelVar
	reportCaller bool
	fields       map[string]interface{}
	mu           sync.RWMutex
}

// Options for configuring the logger
type Options struct {
	Output        io.Writer
	Level         LogLevel
	ReportCaller  bool
	JSONFormat    bool
	InitialFields map[string]interface{}
}

// SetDefaultOptions sets global logger's options
//
// Deprecated.
func SetDefaultOptions(
	output io.Writer,
	level LogLevel,
	reportCaller bool,
) {
	GetLogger().SetOptions(output, level, reportCaller, false)
}

// SetDefaultOptionsFull replaces all global logger options, including initial fields.
func SetDefaultOptionsFull(options Options) {
	globalLogger.configure(options, true)
}

// GetLogger returns the global logger instance.
func GetLogger() *Logger { return globalLogger }

// NewLogger creates an independent logger.
func NewLogger(opts Options) *Logger {
	l := &Logger{levelVar: &slog.LevelVar{}}
	l.configure(opts, true)
	return l
}

func (l *Logger) configure(opts Options, replaceFields bool) {
	if opts.Output == nil {
		opts.Output = os.Stdout
	}
	handlerOpts := &slog.HandlerOptions{
		AddSource: opts.ReportCaller,
		Level:     l.levelVar,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if a.Key == slog.LevelKey {
				if level, ok := a.Value.Any().(slog.Level); ok {
					return slog.String(a.Key, levelToString(level))
				}
			}
			return a
		},
	}

	var handler slog.Handler
	if opts.JSONFormat {
		handler = slog.NewJSONHandler(opts.Output, handlerOpts)
	} else {
		handler = slog.NewTextHandler(opts.Output, handlerOpts)
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	l.levelVar.Set(opts.Level)
	l.reportCaller = opts.ReportCaller
	l.slogger = slog.New(handler)
	if replaceFields {
		l.fields = opts.InitialFields
	}
}

// SetOptions updates the logger while retaining its fields.
func (l *Logger) SetOptions(output io.Writer, level LogLevel, reportCaller, jsonFormat bool) {
	l.configure(Options{Output: output, Level: level, ReportCaller: reportCaller, JSONFormat: jsonFormat}, false)
}

func (l *Logger) SetLevel(level LogLevel) {
	l.levelVar.Set(level)
}

// With returns a new Logger with the given fields added to its context
// Allows for `nested` logger creation
func (l *Logger) With(fields map[string]interface{}) *Logger {
	newFields := make(map[string]interface{})

	l.mu.RLock()
	newLogger := &Logger{
		slogger:      l.slogger,
		levelVar:     l.levelVar,
		reportCaller: l.reportCaller,
		fields:       newFields,
	}
	for k, v := range l.fields {
		newFields[k] = v
	}
	l.mu.RUnlock()

	for k, v := range fields {
		newFields[k] = v
	}

	return newLogger
}

// Keep formatting separate so go vet recognizes printf wrappers without
// treating structured logging methods as format strings.
func (l *Logger) logf(ctx context.Context, level LogLevel, format string, args ...interface{}) {
	if level < l.levelVar.Level() && level != FatalLevel && level != PanicLevel {
		return
	}
	l.log(ctx, level, 4, fmt.Sprintf(format, args...))
}

// callerSkip skips runtime.Callers, log and the public method, plus logf when formatted.
func (l *Logger) log(ctx context.Context, level LogLevel, callerSkip int, msg string, args ...interface{}) {
	// Snapshot configuration before formatting or writing user-provided values.
	l.mu.RLock()
	enabled := level >= l.levelVar.Level()
	slogger, reportCaller, fields := l.slogger, l.reportCaller, l.fields
	l.mu.RUnlock()
	if enabled {
		attrs := make([]slog.Attr, 0, len(fields)+len(args)/2+1)
		for k, v := range fields {
			attrs = append(attrs, slog.Any(k, v))
		}

		// Add args to attrs
		for i := 0; i < len(args); i += 2 {
			if i+1 < len(args) {
				attrs = append(attrs, slog.Any(fmt.Sprint(args[i]), args[i+1]))
			}
		}

		var pc [1]uintptr
		if reportCaller {
			if runtime.Callers(callerSkip, pc[:]) > 0 {
				frame, _ := runtime.CallersFrames(pc[:]).Next()
				attrs = append(attrs, slog.String("caller", fmt.Sprintf("%s:%d", frame.File, frame.Line)))
			}
		}
		if ctx == nil {
			ctx = context.Background()
		}
		record := slog.NewRecord(time.Now(), level, msg, pc[0])
		record.AddAttrs(attrs...)
		_ = slogger.Handler().Handle(ctx, record)
	}

	// Filtering a message must never suppress process termination or panic.
	if level == PanicLevel {
		panic(msg)
	} else if level == FatalLevel {
		os.Exit(1)
	}
}

// Helper methods for each log level

func (l *Logger) Trace(ctx context.Context, msg string, args ...interface{}) {
	l.log(ctx, TraceLevel, 3, msg, args...)
}

func (l *Logger) Debug(ctx context.Context, msg string, args ...interface{}) {
	l.log(ctx, DebugLevel, 3, msg, args...)
}

func (l *Logger) Info(ctx context.Context, msg string, args ...interface{}) {
	l.log(ctx, InfoLevel, 3, msg, args...)
}

func (l *Logger) Warn(ctx context.Context, msg string, args ...interface{}) {
	l.log(ctx, WarnLevel, 3, msg, args...)
}

func (l *Logger) Error(ctx context.Context, msg string, args ...interface{}) {
	l.log(ctx, ErrorLevel, 3, msg, args...)
}

func (l *Logger) Fatal(ctx context.Context, msg string, args ...interface{}) {
	l.log(ctx, FatalLevel, 3, msg, args...)
}

func (l *Logger) Panic(ctx context.Context, msg string, args ...interface{}) {
	l.log(ctx, PanicLevel, 3, msg, args...)
}

func (l *Logger) Tracef(ctx context.Context, msg string, args ...interface{}) {
	l.logf(ctx, TraceLevel, msg, args...)
}

func (l *Logger) Debugf(ctx context.Context, msg string, args ...interface{}) {
	l.logf(ctx, DebugLevel, msg, args...)
}

func (l *Logger) Infof(ctx context.Context, msg string, args ...interface{}) {
	l.logf(ctx, InfoLevel, msg, args...)
}

func (l *Logger) Warnf(ctx context.Context, msg string, args ...interface{}) {
	l.logf(ctx, WarnLevel, msg, args...)
}

func (l *Logger) Errorf(ctx context.Context, msg string, args ...interface{}) {
	l.logf(ctx, ErrorLevel, msg, args...)
}

func (l *Logger) Fatalf(ctx context.Context, msg string, args ...interface{}) {
	l.logf(ctx, FatalLevel, msg, args...)
}

func (l *Logger) Panicf(ctx context.Context, msg string, args ...interface{}) {
	l.logf(ctx, PanicLevel, msg, args...)
}

// Logf formats log messages, uses global logger
//
// Deprecated. Use the corresponding formatted method, such as Logger.Infof.
func Logf(ll LogLevel, format string, args ...interface{}) {
	GetLogger().logf(context.Background(), ll, format, args...)
}

// Logln formats log messages and adds a newline separator.
//
// Deprecated. Use the corresponding formatted method, such as Logger.Infof.
func Logln(ll LogLevel, format string, args ...interface{}) {
	GetLogger().logf(context.Background(), ll, format, args...)
}

// levelToString converts a slog.Level to a human-readable string representation
func levelToString(level slog.Level) string {
	switch level {
	case TraceLevel:
		return "TRACE"
	case DebugLevel:
		return "DEBUG"
	case InfoLevel:
		return "INFO"
	case WarnLevel:
		return "WARN"
	case ErrorLevel:
		return "ERROR"
	case FatalLevel:
		return "FATAL"
	case PanicLevel:
		return "PANIC"
	default:
		return level.String()
	}
}
