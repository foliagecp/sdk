package logger

import "fmt"

const (
	// DefaultCLILevel selects Info in the public -ll scale.
	DefaultCLILevel = 4
	CLILevelHelp    = "Log level [0;6]: panic, fatal, error, warn, info, debug, trace"
)

// LevelFromCLI converts the -ll flag to a slog severity.
func LevelFromCLI(value int) (LogLevel, error) {
	levels := [...]LogLevel{PanicLevel, FatalLevel, ErrorLevel, WarnLevel, InfoLevel, DebugLevel, TraceLevel}
	if value < 0 || value >= len(levels) {
		return 0, fmt.Errorf("invalid log level %d: expected 0 through %d", value, len(levels)-1)
	}
	return levels[value], nil
}
