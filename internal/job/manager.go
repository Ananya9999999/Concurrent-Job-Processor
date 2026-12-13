package job

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"
)

var ErrQueueClosed = errors.New("job queue is closed")

type Manager struct {
	mu     sync.RWMutex
	jobs   map[string]*Job
	queue  chan *Job
	closed bool
	close  sync.Once
}

func NewManager(queueCapacity int) *Manager {
	if queueCapacity < 1 {
		queueCapacity = 1
	}
	return &Manager{
		jobs:  make(map[string]*Job),
		queue: make(chan *Job, queueCapacity),
	}
}

func newID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate job ID: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// Submit stores a new job and places it on the worker queue.
func (m *Manager) Submit(ctx context.Context, jobType string, payload map[string]any, maxRetries int) (*Job, error) {
	id, err := newID()
	if err != nil {
		return nil, err
	}
	if maxRetries < 0 {
		maxRetries = 0
	}

	now := time.Now().UTC()
	j := &Job{
		ID:         id,
		Type:       jobType,
		Payload:    clonePayload(payload),
		Status:     StatusPending,
		MaxRetries: maxRetries,
		CreatedAt:  now,
		UpdatedAt:  now,
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, ErrQueueClosed
	}
	m.jobs[id] = j
	m.mu.Unlock()

	select {
	case m.queue <- j:
		return copyJob(j), nil
	case <-ctx.Done():
		m.mu.Lock()
		delete(m.jobs, id)
		m.mu.Unlock()
		return nil, ctx.Err()
	}
}

func (m *Manager) Get(id string) (*Job, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	j, ok := m.jobs[id]
	if !ok {
		return nil, false
	}
	return copyJob(j), true
}

func (m *Manager) List() []*Job {
	m.mu.RLock()
	defer m.mu.RUnlock()

	result := make([]*Job, 0, len(m.jobs))
	for _, j := range m.jobs {
		result = append(result, copyJob(j))
	}
	return result
}

// Update changes a job while holding the manager lock.
func (m *Manager) Update(id string, update func(*Job)) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.jobs[id]
	if !ok {
		return false
	}
	update(j)
	j.UpdatedAt = time.Now().UTC()
	return true
}

func (m *Manager) Queue() <-chan *Job {
	return m.queue
}

// CloseQueue is safe to call more than once. Call it only after HTTP
// handlers have stopped, so no new submissions can race with channel closure.
func (m *Manager) CloseQueue() {
	m.close.Do(func() {
		m.mu.Lock()
		m.closed = true
		close(m.queue)
		m.mu.Unlock()
	})
}

func clonePayload(src map[string]any) map[string]any {
	if src == nil {
		return map[string]any{}
	}
	dst := make(map[string]any, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func copyJob(src *Job) *Job {
	if src == nil {
		return nil
	}
	dst := *src
	dst.Payload = clonePayload(src.Payload)
	return &dst
}
