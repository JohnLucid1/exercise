package main

import (
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

type Queue struct {
	mu      sync.Mutex
	msgs    []string
	waiters []chan string
}

func (q *Queue) put(msg string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.waiters) > 0 {
		ch := q.waiters[0]
		q.waiters = q.waiters[1:]
		ch <- msg
	} else {
		q.msgs = append(q.msgs, msg)
	}
}

func (q *Queue) get(timeout int) (string, bool) {
	q.mu.Lock()
	if len(q.msgs) > 0 {
		msg := q.msgs[0]
		q.msgs = q.msgs[1:]
		q.mu.Unlock()
		return msg, true
	}
	if timeout <= 0 {
		q.mu.Unlock()
		return "", false
	}
	ch := make(chan string, 1)
	q.waiters = append(q.waiters, ch)
	q.mu.Unlock()

	select {
	case msg := <-ch:
		return msg, true
	case <-time.After(time.Duration(timeout) * time.Second):
		q.mu.Lock()
		for i, c := range q.waiters {
			if c == ch {
				q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
				q.mu.Unlock()
				return "", false
			}
		}
		q.mu.Unlock()
		return <-ch, true
	}
}

var (
	mu     sync.Mutex
	queues = map[string]*Queue{}
)

func getQueue(name string) *Queue {
	mu.Lock()
	defer mu.Unlock()
	if queues[name] == nil {
		queues[name] = &Queue{}
	}
	return queues[name]
}

func handler(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Path[1:]
	if name == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	q := getQueue(name)
	switch r.Method {
	case http.MethodPut:
		v := r.URL.Query().Get("v")
		if v == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		q.put(v)
	case http.MethodGet:
		timeout, _ := strconv.Atoi(r.URL.Query().Get("timeout"))
		if msg, ok := q.get(timeout); ok {
			w.Write([]byte(msg))
		} else {
			w.WriteHeader(http.StatusNotFound)
		}
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func main() {
	if len(os.Args) < 2 {
		os.Stderr.WriteString("usage: " + os.Args[0] + " <port>\n")
		os.Exit(1)
	}
	http.HandleFunc("/", handler)
	http.ListenAndServe(":"+os.Args[1], nil)
}
