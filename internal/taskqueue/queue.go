package taskqueue

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var ErrNotFound = errors.New("task not found")

type Queue struct {
	mu        sync.RWMutex
	tasks     map[string]*Task
	queue     chan *Task
	workers   int
	stopCh    chan struct{}
	wg        sync.WaitGroup
	idCounter uint64

	totalSubmitted int64
	totalDone      int64
	totalFailed    int64
}

func NewQueue(workers int) *Queue {
	if workers <= 0 {
		workers = 1
	}
	return &Queue{
		tasks:   make(map[string]*Task),
		queue:   make(chan *Task, 128),
		workers: workers,
		stopCh:  make(chan struct{}),
	}
}

func (q *Queue) Start() {
	for i := 0; i < q.workers; i++ {
		q.wg.Add(1)
		go q.workerLoop(i + 1)
	}
}

func (q *Queue) Stop() {
	close(q.stopCh)
	q.wg.Wait()
}

func (q *Queue) Submit(kind TaskKind, input string) (*Task, error) {
	if input == "" {
		return nil, errors.New("input is empty")
	}

	id := q.nextID()

	task := &Task{
		ID:        id,
		Kind:      kind,
		Input:     input,
		Status:    StatusPending,
		CreatedAt: time.Now(),
	}

	q.mu.Lock()
	q.tasks[id] = task
	q.mu.Unlock()

	atomic.AddInt64(&q.totalSubmitted, 1)

	select {
	case q.queue <- task:

	default:

		q.queue <- task
	}

	return task, nil
}

func (q *Queue) Get(id string) (*Task, error) {
	q.mu.RLock()
	defer q.mu.RUnlock()

	task, ok := q.tasks[id]
	if !ok {
		return nil, ErrNotFound
	}
	return task, nil
}

func (q *Queue) List() []*Task {
	q.mu.RLock()
	defer q.mu.RUnlock()

	out := make([]*Task, 0, len(q.tasks))
	for _, t := range q.tasks {
		out = append(out, t)
	}
	return out
}

func (q *Queue) GetMetrics() Metrics {
	q.mu.RLock()
	defer q.mu.RUnlock()

	queued := 0
	inProgress := 0
	for _, t := range q.tasks {
		switch t.Status {
		case StatusPending:
			queued++
		case StatusRunning:
			inProgress++
		}
	}

	return Metrics{
		TotalSubmitted: int(atomic.LoadInt64(&q.totalSubmitted)),
		TotalDone:      int(atomic.LoadInt64(&q.totalDone)),
		TotalFailed:    int(atomic.LoadInt64(&q.totalFailed)),
		Queued:         queued,
		InProgress:     inProgress,
	}
}

func (q *Queue) workerLoop(workerID int) {
	defer q.wg.Done()

	for {
		select {
		case <-q.stopCh:
			return
		case task := <-q.queue:
			q.runTask(task)
		}
	}
}

func (q *Queue) runTask(task *Task) {
	q.mu.Lock()
	task.Status = StatusRunning
	task.StartedAt = time.Now()
	q.mu.Unlock()

	var (
		output string
		err    error
	)

	switch task.Kind {
	case TaskKindToUpper:
		output, err = handleToUpper(task.Input)
	case TaskKindReverse:
		output, err = handleReverse(task.Input)
	case TaskKindDownloadURL:
		output, err = handleDownloadURL(task.Input)
	default:
		err = fmt.Errorf("unknown task kind: %s", task.Kind)
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	task.EndedAt = time.Now()
	if err != nil {
		task.Status = StatusFailed
		task.Error = err.Error()
		atomic.AddInt64(&q.totalFailed, 1)
		return
	}

	task.Status = StatusDone
	task.Output = output
	atomic.AddInt64(&q.totalDone, 1)
}

func (q *Queue) nextID() string {
	n := atomic.AddUint64(&q.idCounter, 1)
	return fmt.Sprintf("task-%d", n)
}

func handleToUpper(s string) (string, error) {
	time.Sleep(200 * time.Millisecond)
	return strings.ToUpper(s), nil
}

func handleReverse(s string) (string, error) {
	time.Sleep(300 * time.Millisecond)
	runes := []rune(s)
	for i, j := 0, len(runes)-1; i < j; i, j = i+1, j-1 {
		runes[i], runes[j] = runes[j], runes[i]
	}
	return string(runes), nil
}

func handleDownloadURL(url string) (string, error) {
	if !strings.HasPrefix(url, "http://") && !strings.HasPrefix(url, "https://") {
		return "", errors.New("url must start with http:// or https://")
	}

	client := &http.Client{
		Timeout: 5 * time.Second,
	}

	resp, err := client.Get(url)
	if err != nil {
		return "", fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("read body failed: %w", err)
	}

	return fmt.Sprintf("status=%d, length=%d", resp.StatusCode, len(body)), nil
}
