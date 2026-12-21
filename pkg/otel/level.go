package otel

import (
	"os"
	"sync/atomic"
)

type Level string

const (
	LevelOff     Level = "off"
	LevelBasic   Level = "basic"
	LevelVerbose Level = "verbose"

	DefaultLevel = LevelOff
)

var cachedLevel atomic.Int32

func init() {
	RefreshLevel()
}

func ParseLevel(v string) Level {
	return Level(v).normalized()
}

// CurrentLevel returns the cached trace level without hitting os.Getenv on the hot path.
func CurrentLevel() Level {
	return levelFromRank(cachedLevel.Load())
}

// RefreshLevel reloads KINM_TRACE_LEVEL from the environment into the atomic cache.
func RefreshLevel() Level {
	l := ParseLevel(os.Getenv("KINM_TRACE_LEVEL"))
	SetLevel(l)
	return l
}

// SetLevel updates the cached trace level directly (useful for tests and runtime configuration).
func SetLevel(l Level) {
	cachedLevel.Store(int32(levelRank(l.normalized())))
}

func (l Level) normalized() Level {
	switch l {
	case LevelOff, LevelBasic, LevelVerbose:
		return l
	default:
		return DefaultLevel
	}
}

func (l Level) Enabled(min Level) bool {
	return levelRank(l.normalized()) >= levelRank(min.normalized())
}

func levelRank(l Level) int {
	switch l {
	case LevelVerbose:
		return 2
	case LevelBasic:
		return 1
	default:
		return 0
	}
}

func levelFromRank(rank int32) Level {
	switch rank {
	case 2:
		return LevelVerbose
	case 1:
		return LevelBasic
	default:
		return LevelOff
	}
}
