package main

import (
	"flag"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Queue struct {
	mu       sync.Mutex
	messages []string
	waiters  []chan string
}

var (
	queuesMu sync.Mutex
	queues   = make(map[string]*Queue)
)

func getQueue(name string) *Queue {
	queuesMu.Lock()
	defer queuesMu.Unlock()
	q, ok := queues[name]
	if !ok {
		q = &Queue{}
		queues[name] = q
	}
	return q
}

func removeWaiter(q *Queue, ch chan string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, waiter := range q.waiters {
		if waiter == ch {
			q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
			return true
		}
	}
	return false
}

func queueHandler(w http.ResponseWriter, r *http.Request) {
	queueName := strings.TrimPrefix(r.URL.Path, "/")
	if queueName == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	switch r.Method {
	case http.MethodPut:
		vals, ok := r.URL.Query()["v"]
		if !ok || len(vals) == 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		val := vals[0]

		q := getQueue(queueName)
		q.mu.Lock()
		if len(q.waiters) > 0 {
			ch := q.waiters[0]
			q.waiters = q.waiters[1:]
			q.mu.Unlock()
			ch <- val
		} else {
			q.messages = append(q.messages, val)
			q.mu.Unlock()
		}

	case http.MethodGet:
		q := getQueue(queueName)
		q.mu.Lock()
		if len(q.messages) > 0 {
			msg := q.messages[0]
			q.messages = q.messages[1:]
			q.mu.Unlock()
			w.Write([]byte(msg))
			return
		}

		timeoutStr := r.URL.Query().Get("timeout")
		if timeoutStr == "" {
			q.mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
			return
		}

		timeout, err := strconv.Atoi(timeoutStr)
		if err != nil || timeout <= 0 {
			q.mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
			return
		}

		ch := make(chan string, 1)
		q.waiters = append(q.waiters, ch)
		q.mu.Unlock()

		timer := time.NewTimer(time.Duration(timeout) * time.Second)
		defer timer.Stop()

		select {
		case msg := <-ch:
			w.Write([]byte(msg))
		case <-timer.C:
			if removeWaiter(q, ch) {
				w.WriteHeader(http.StatusNotFound)
			} else {
				w.Write([]byte(<-ch))
			}
		case <-r.Context().Done():
			if !removeWaiter(q, ch) {
				<-ch
			}
		}

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func main() {
	port := flag.String("port", "80", "port to listen on")
	flag.Parse()

	if flag.NArg() > 0 {
		*port = flag.Arg(0)
	}

	http.HandleFunc("/", queueHandler)

	addr := ":" + *port
	if err := http.ListenAndServe(addr, nil); err != nil {
		fmt.Printf("Error starting server: %v\n", err)
	}
}
