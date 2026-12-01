package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// SSEEvent represents a real-time local event pushed to connected browser tabs.
type SSEEvent struct {
	Type string `json:"type"`
	Data any    `json:"data"`
}

// EventBroker broadcasts local process logs, progress updates, and tunnel URLs
// over Server-Sent Events (GET /api/events).
type EventBroker struct {
	mu      sync.Mutex
	clients map[chan SSEEvent]struct{}
}

func NewEventBroker() *EventBroker {
	return &EventBroker{
		clients: make(map[chan SSEEvent]struct{}),
	}
}

func (b *EventBroker) Publish(eventType string, data any) {
	ev := SSEEvent{Type: eventType, Data: data}
	b.mu.Lock()
	for ch := range b.clients {
		select {
		case ch <- ev:
		default:
			// Drop if client is severely backed up so processes never block.
		}
	}
	b.mu.Unlock()
}

func (b *EventBroker) ServeSSE(w http.ResponseWriter, r *http.Request, initialSnapshot func() any) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-store")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	ch := make(chan SSEEvent, 64)
	b.mu.Lock()
	b.clients[ch] = struct{}{}
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		delete(b.clients, ch)
		b.mu.Unlock()
	}()

	writeEvent := func(ev SSEEvent) error {
		raw, err := json.Marshal(ev)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", raw); err != nil {
			return err
		}
		flusher.Flush()
		return nil
	}

	if initialSnapshot != nil {
		_ = writeEvent(SSEEvent{
			Type: "snapshot",
			Data: initialSnapshot(),
		})
	}

	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			if _, err := w.Write([]byte(": keepalive\n\n")); err != nil {
				return
			}
			flusher.Flush()
		case ev := <-ch:
			if err := writeEvent(ev); err != nil {
				return
			}
		}
	}
}
