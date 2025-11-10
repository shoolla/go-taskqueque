package main

import (
	"log"
	"net/http"
	"os"
	"strconv"

	"go-taskqueue/internal/api"
	"go-taskqueue/internal/taskqueue"
)

func main() {

	workers := 4
	if ws := os.Getenv("WORKERS"); ws != "" {
		if v, err := strconv.Atoi(ws); err == nil && v > 0 {
			workers = v
		}
	}

	queue := taskqueue.NewQueue(workers)
	queue.Start()
	defer queue.Stop()

	router := api.NewRouter(queue)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	log.Printf("taskqueue is listening on :%s with %d workers\n", port, workers)

	if err := http.ListenAndServe(":"+port, router); err != nil {
		log.Fatal(err)
	}
}
