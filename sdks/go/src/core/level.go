package core

import (
	"fmt"
	"strings"
)

// Level represents the severity level of a log event.
type Level uint8

const (
	// Keep these numeric values stable: Level is persisted and transmitted as uint8.
	LevelDebug  Level = 0
	LevelInfo   Level = 1
	LevelNotice Level = 2
	LevelWarn   Level = 3
	LevelError  Level = 4
	LevelFatal  Level = 5
)

// String returns the lower-case string representation of the level.
func (l Level) String() string {
	switch l {
	case LevelDebug:
		return "debug"
	case LevelInfo:
		return "info"
	case LevelNotice:
		return "notice"
	case LevelWarn:
		return "warn"
	case LevelError:
		return "error"
	case LevelFatal:
		return "fatal"
	default:
		return "info"
	}
}

// ParseLevel parses a string into a Level. Defaults to LevelInfo on unknown input.
func ParseLevel(s string) Level {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug":
		return LevelDebug
	case "info":
		return LevelInfo
	case "notice":
		return LevelNotice
	case "warn", "warning":
		return LevelWarn
	case "error":
		return LevelError
	case "fatal":
		return LevelFatal
	default:
		return LevelInfo
	}
}

// Parse parses a string into a Level. Defaults to LevelInfo on unknown input.
func Parse(s string) Level {
	return ParseLevel(s)
}

func parseLevelStrict(s string) (Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug":
		return LevelDebug, nil
	case "info":
		return LevelInfo, nil
	case "notice":
		return LevelNotice, nil
	case "warn", "warning":
		return LevelWarn, nil
	case "error":
		return LevelError, nil
	case "fatal":
		return LevelFatal, nil
	default:
		return LevelInfo, fmt.Errorf("unknown level %q", s)
	}
}
