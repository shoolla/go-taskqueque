package api

import (
	"encoding/json"
	"net/http"
	"strings"

	"go-taskqueue/internal/taskqueue"
)

type createTaskRequest struct {
	Kind  string `json:"kind"`
	Input string `json:"input"`
}

type createTaskResponse struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

func NewRouter(q *taskqueue.Queue) http.Handler {
	mux := http.NewServeMux()

	// healthcheck
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	// создать задачу или получить список задач
	mux.HandleFunc("/tasks", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			handleCreateTask(q, w, r)
		case http.MethodGet:
			handleListTasks(q, w, r)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	// получить задачу по id: /tasks/{id}
	mux.HandleFunc("/tasks/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/tasks/")
		if id == "" {
			http.Error(w, "missing id", http.StatusBadRequest)
			return
		}
		handleGetTask(q, w, r, id)
	})

	// простые метрики
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		metrics := q.GetMetrics()
		writeJSON(w, metrics, http.StatusOK)
	})

	// корневая страница
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("go-taskqueue: use /tasks and /metrics"))
	})

	return mux
}

func handleCreateTask(q *taskqueue.Queue, w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	var req createTaskRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}

	kind := taskqueue.TaskKind(req.Kind)
	switch kind {
	case taskqueue.TaskKindToUpper,
		taskqueue.TaskKindReverse,
		taskqueue.TaskKindDownloadURL:
		// ok
	default:
		http.Error(w, "unsupported kind", http.StatusBadRequest)
		return
	}

	task, err := q.Submit(kind, req.Input)
	if err != nil {
		http.Error(w, "cannot submit task: "+err.Error(), http.StatusBadRequest)
		return
	}

	resp := createTaskResponse{
		ID:     task.ID,
		Status: string(task.Status),
	}

	writeJSON(w, resp, http.StatusAccepted)
}

func handleListTasks(q *taskqueue.Queue, w http.ResponseWriter, r *http.Request) {
	tasks := q.List()
	writeJSON(w, tasks, http.StatusOK)
}

func handleGetTask(q *taskqueue.Queue, w http.ResponseWriter, r *http.Request, id string) {
	task, err := q.Get(id)
	if err == taskqueue.ErrNotFound {
		http.Error(w, "task not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	writeJSON(w, task, http.StatusOK)
}

func writeJSON(w http.ResponseWriter, v any, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
