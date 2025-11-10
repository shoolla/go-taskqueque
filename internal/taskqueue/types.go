package taskqueue

import "time"

type TaskStatus string

const (
	StatusPending TaskStatus = "pending"
	StatusRunning TaskStatus = "running"
	StatusDone    TaskStatus = "done"
	StatusFailed  TaskStatus = "failed"
)

type TaskKind string

const (
	TaskKindToUpper     TaskKind = "to_upper"
	TaskKindReverse     TaskKind = "reverse"
	TaskKindDownloadURL TaskKind = "download_url"
)

type Task struct {
	ID        string     `json:"id"`
	Kind      TaskKind   `json:"kind"`
	Input     string     `json:"input"`
	Output    string     `json:"output,omitempty"`
	Error     string     `json:"error,omitempty"`
	Status    TaskStatus `json:"status"`
	CreatedAt time.Time  `json:"created_at"`
	StartedAt time.Time  `json:"started_at,omitempty"`
	EndedAt   time.Time  `json:"ended_at,omitempty"`
}

type Metrics struct {
	TotalSubmitted int `json:"total_submitted"`
	TotalDone      int `json:"total_done"`
	TotalFailed    int `json:"total_failed"`
	Queued         int `json:"queued"`
	InProgress     int `json:"in_progress"`
}
