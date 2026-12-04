package main

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
)

// testWaitTimeout only bounds how long a test waits for something that is expected to happen,
// so a broken test fails instead of hanging. Passing tests never wait for it.
const testWaitTimeout = 10 * time.Second

func TestMain(m *testing.M) {
	// Poll quickly in tests. The intervals are read by the importer goroutines, so they are set once here,
	// before any test starts one, and never written by the tests themselves.
	defaultPollInterval = time.Millisecond * 100
	defaultForcePollInterval = time.Millisecond * 150

	m.Run()
}

// runExecute runs execute in its own goroutine until `until` returns, then cancels the context and waits
// until execute has returned. It receives every event that execute sends to confirmed in the meantime
// (so execute never blocks on the unbuffered channel) and returns them.
//
// Execute always does its first poll before it checks the context, so with an `until` that returns
// immediately this runs exactly the first poll (see executeOnce).
func runExecute[T any](execute func(context.Context), confirmed <-chan T, until func()) []T {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		execute(ctx)
	}()

	received := make(chan []T, 1)
	go func() {
		var events []T
		for {
			select {
			case event, ok := <-confirmed:
				if !ok { // CreatedLessonsImporter closes the channel on exit
					confirmed = nil
					continue
				}
				events = append(events, event)

			case <-done:
				received <- events
				return
			}
		}
	}()

	until()
	cancel()
	return <-received
}

// executeOnce runs the first poll of execute (which processes the queued events) and returns the events it confirmed.
func executeOnce[T any](execute func(context.Context), confirmed <-chan T) []T {
	return runExecute(execute, confirmed, func() {})
}

// waitForSignal waits until something is sent to signal.
func waitForSignal(t *testing.T, signal <-chan struct{}, msgAndArgs ...interface{}) bool {
	t.Helper()
	select {
	case <-signal:
		return true
	case <-time.After(testWaitTimeout):
		t.Errorf("timeout after %s: %v", testWaitTimeout, msgAndArgs)
		return false
	}
}

// notify returns a mock Run function that sends a signal to the channel without ever blocking.
func notify(signal chan struct{}) func(mock.Arguments) {
	return func(mock.Arguments) {
		select {
		case signal <- struct{}{}:
		default:
		}
	}
}

// syncBuffer is an io.Writer for the output of the code under test, which is written from other goroutines.
// It is safe for concurrent use and lets a test wait for output instead of sleeping.
type syncBuffer struct {
	mu      sync.Mutex
	buf     bytes.Buffer
	written chan struct{} // closed on the next write
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.written != nil {
		close(b.written)
		b.written = nil
	}
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *syncBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

// waitFor blocks until text has been written at least count times. It returns false if that does not happen
// before abort is closed (nil means never) or testWaitTimeout expires.
func (b *syncBuffer) waitFor(text string, count int, abort <-chan struct{}) bool {
	timeout := time.After(testWaitTimeout)
	for {
		b.mu.Lock()
		if strings.Count(b.buf.String(), text) >= count {
			b.mu.Unlock()
			return true
		}
		if b.written == nil {
			b.written = make(chan struct{})
		}
		written := b.written
		b.mu.Unlock()

		select {
		case <-written:
		case <-abort:
			return false
		case <-timeout:
			return false
		}
	}
}
