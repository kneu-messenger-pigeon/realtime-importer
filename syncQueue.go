package main

import "sync"

// syncQueue is the queue of events an importer waits to confirm. AddEvent appends to it from the dispatcher
// goroutine, while the importer's Execute goroutine reads it and removes the processed events.
//
// Events are only appended at the tail, and only the Execute goroutine removes them, from the head.
// So a snapshot taken under the lock stays valid after the lock is released: appending never writes into
// the snapshot's elements, and they are removed only after Execute has processed them.
type syncQueue[T any] struct {
	mutex  sync.Mutex
	events []T
}

func (queue *syncQueue[T]) add(event T) {
	queue.mutex.Lock()
	queue.events = append(queue.events, event)
	queue.mutex.Unlock()
}

// snapshot returns the events queued so far. The caller must not modify them.
func (queue *syncQueue[T]) snapshot() []T {
	queue.mutex.Lock()
	defer queue.mutex.Unlock()
	return queue.events
}

// removeHead removes the first count events, i.e. the events of a snapshot that has been processed.
func (queue *syncQueue[T]) removeHead(count int) {
	queue.mutex.Lock()
	queue.events = queue.events[count:]
	queue.mutex.Unlock()
}
