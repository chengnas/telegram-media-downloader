package app

import (
	"time"
)

// The maintenance log viewer boots from /api/maintenance/logs/recent and
// then tails the live `log` WebSocket stream. 3.x logs to standard output,
// so there is no log file to tail: the server keeps the newest structured
// log lines in this in-memory ring instead. Only lines emitted through a
// structured path land here (backup events today, plus App.logf); the many
// fmt.Fprintf(a.output, ...) call sites still go to stdout only, where the
// container's json-file log rotation covers them.
const logRingCapacity = 2000

type logEntry struct {
	TS     int64  `json:"ts"`
	Source string `json:"source"`
	Level  string `json:"level"`
	Msg    string `json:"msg"`
}

// recordLog appends one line, dropping the oldest once the ring is full.
func (a *App) recordLog(source, level, msg string) {
	if msg == "" {
		return
	}
	a.recordLogAt(source, level, msg, time.Now().UnixMilli())
}

func (a *App) recordLogAt(source, level, msg string, ts int64) {
	a.logRingMu.Lock()
	defer a.logRingMu.Unlock()
	if len(a.logRing) >= logRingCapacity {
		copy(a.logRing, a.logRing[1:])
		a.logRing = a.logRing[:len(a.logRing)-1]
	}
	a.logRing = append(a.logRing, logEntry{TS: ts, Source: source, Level: level, Msg: msg})
}

// recentLogs returns the newest limit lines, oldest first, as the viewer
// renders them in arrival order and appends live lines after them.
func (a *App) recentLogs(limit int) []logEntry {
	a.logRingMu.Lock()
	defer a.logRingMu.Unlock()
	if limit <= 0 {
		limit = 200
	}
	if limit > len(a.logRing) {
		limit = len(a.logRing)
	}
	out := make([]logEntry, limit)
	copy(out, a.logRing[len(a.logRing)-limit:])
	return out
}
