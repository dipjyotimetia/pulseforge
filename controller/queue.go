package controller

import (
	"sync"

	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
)

// frameQueue is a worker's ordered inbox of control frames. Unlike a
// channel it can take a frame back at the front, so a Session stream that
// fails to send hands the frame to the next stream without reordering it
// behind later commands (a Pause must not overtake its Resume).
type frameQueue struct {
	mu     sync.Mutex
	frames []*workerv0.SessionFrame
	depth  int
	// ready holds one token whenever frames may be waiting.
	ready chan struct{}
}

func newFrameQueue(depth int) *frameQueue {
	return &frameQueue{depth: depth, ready: make(chan struct{}, 1)}
}

// room reports whether n more frames fit under the depth bound.
func (q *frameQueue) room(n int) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.frames)+n <= q.depth
}

// push appends a frame, or reports false when the queue is full.
func (q *frameQueue) push(f *workerv0.SessionFrame) bool {
	q.mu.Lock()
	if len(q.frames) >= q.depth {
		q.mu.Unlock()
		return false
	}
	q.frames = append(q.frames, f)
	q.mu.Unlock()
	q.signal()
	return true
}

// pushFront puts frames back at the head in their order. It ignores the
// depth bound: these frames were already admitted once.
func (q *frameQueue) pushFront(fs ...*workerv0.SessionFrame) {
	if len(fs) == 0 {
		return
	}
	q.mu.Lock()
	q.frames = append(append([]*workerv0.SessionFrame(nil), fs...), q.frames...)
	q.mu.Unlock()
	q.signal()
}

// pop takes the oldest frame.
func (q *frameQueue) pop() (*workerv0.SessionFrame, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.frames) == 0 {
		return nil, false
	}
	f := q.frames[0]
	q.frames[0] = nil
	q.frames = q.frames[1:]
	return f, true
}

func (q *frameQueue) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.frames)
}

func (q *frameQueue) signal() {
	select {
	case q.ready <- struct{}{}:
	default:
	}
}
