package obs

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

type Level string

const (
	LevelDebug Level = "debug"
	LevelInfo  Level = "info"
	LevelWarn  Level = "warn"
	LevelError Level = "error"
)

type Logger struct {
	mu     sync.Mutex
	out    io.Writer
	level  Level
	format string
}

func NewLogger(level, format string) *Logger {
	l := &Logger{
		out:    os.Stdout,
		level:  Level(level),
		format: format,
	}
	if l.level == "" {
		l.level = LevelInfo
	}
	if l.format == "" {
		l.format = "text"
	}
	return l
}

func (l *Logger) SetOutput(w io.Writer) {
	l.mu.Lock()
	l.out = w
	l.mu.Unlock()
}

func (l *Logger) enabled(lvl Level) bool {
	order := map[Level]int{LevelDebug: 0, LevelInfo: 1, LevelWarn: 2, LevelError: 3}
	return order[lvl] >= order[l.level]
}

func (l *Logger) log(lvl Level, msg string, fields map[string]any) {
	if !l.enabled(lvl) {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.format == "json" {
		entry := map[string]any{
			"ts":    time.Now().UTC().Format(time.RFC3339Nano),
			"level": string(lvl),
			"msg":   msg,
		}
		for k, v := range fields {
			entry[k] = v
		}
		b, _ := json.Marshal(entry)
		fmt.Fprintln(l.out, string(b))
	} else {
		fmt.Fprintf(l.out, "%s [%s] %s", time.Now().UTC().Format("2006-01-02T15:04:05.000Z07:00"), lvl, msg)
		for k, v := range fields {
			fmt.Fprintf(l.out, " %s=%v", k, v)
		}
		fmt.Fprintln(l.out)
	}
}

func (l *Logger) Debug(msg string, fields ...any) { l.log(LevelDebug, msg, toMap(fields)) }
func (l *Logger) Info(msg string, fields ...any)  { l.log(LevelInfo, msg, toMap(fields)) }
func (l *Logger) Warn(msg string, fields ...any)  { l.log(LevelWarn, msg, toMap(fields)) }
func (l *Logger) Error(msg string, fields ...any) { l.log(LevelError, msg, toMap(fields)) }

func toMap(fields []any) map[string]any {
	if len(fields) == 0 {
		return nil
	}
	m := make(map[string]any, len(fields)/2+1)
	for i := 0; i+1 < len(fields); i += 2 {
		key, ok := fields[i].(string)
		if !ok {
			continue
		}
		m[key] = fields[i+1]
	}
	return m
}
