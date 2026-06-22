package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type waiter struct {
	ready     chan struct{}
	active    bool
	delivered bool
	msg       string
}

type queue struct {
	msgs    []string
	waiters []*waiter
}

type broker struct {
	mu     sync.Mutex
	queues map[string]*queue
}

func newBroker() *broker {
	return &broker{queues: make(map[string]*queue)}
}

func (b *broker) getQueue(name string) *queue {
	q := b.queues[name]
	if q == nil {
		q = &queue{}
		b.queues[name] = q
	}
	return q
}

func (q *queue) dequeue() (string, bool) {
	if len(q.msgs) == 0 {
		return "", false
	}
	msg := q.msgs[0]
	q.msgs = q.msgs[1:]
	return msg, true
}

func (b *broker) put(name, msg string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	q := b.getQueue(name)

	for len(q.waiters) > 0 {
		w := q.waiters[0]
		q.waiters = q.waiters[1:]

		if !w.active {
			continue
		}

		w.active = false
		w.delivered = true
		w.msg = msg
		close(w.ready)
		return
	}

	q.msgs = append(q.msgs, msg)
}

func (b *broker) pop(name string) (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.getQueue(name).dequeue()
}

func (b *broker) wait(ctx context.Context, name string, d time.Duration) (string, bool) {
	w := &waiter{
		ready:  make(chan struct{}),
		active: true,
	}

	b.mu.Lock()
	q := b.getQueue(name)

	if msg, ok := q.dequeue(); ok {
		b.mu.Unlock()
		return msg, true
	}

	q.waiters = append(q.waiters, w)
	b.mu.Unlock()

	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-w.ready:
		return w.msg, true
	case <-timer.C:
	case <-ctx.Done():
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if w.delivered {
		return w.msg, true
	}

	w.active = false
	return "", false
}

func (b *broker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/")
	if name == "" {
		http.NotFound(w, r)
		return
	}

	switch r.Method {
	case http.MethodPut:
		values, ok := r.URL.Query()["v"]
		if !ok || len(values) == 0 || values[0] == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		b.put(name, values[0])

	case http.MethodGet:
		if msg, ok := b.pop(name); ok {
			w.Write([]byte(msg))
			return
		}

		timeout := r.URL.Query().Get("timeout")
		if timeout == "" {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		seconds, err := strconv.Atoi(timeout)
		if err != nil || seconds < 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		if msg, ok := b.wait(r.Context(), name, time.Duration(seconds)*time.Second); ok {
			w.Write([]byte(msg))
			return
		}

		w.WriteHeader(http.StatusNotFound)

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: queue-broker <port>")
		os.Exit(1)
	}

	addr := os.Args[1]
	if !strings.HasPrefix(addr, ":") {
		addr = ":" + addr
	}

	if err := http.ListenAndServe(addr, newBroker()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
