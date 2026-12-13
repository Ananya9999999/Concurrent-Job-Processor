package worker

import (
	"log"
	"sync"
	"time"

	"concurrent-job-processor/internal/job"
)

type Pool struct {
	manager *job.Manager
	workers int
	logger  *log.Logger
	wg      sync.WaitGroup
}

func NewPool(manager *job.Manager, workerCount int, logger *log.Logger) *Pool {
	if workerCount < 1 {
		workerCount = 1
	}
	return &Pool{
		manager: manager,
		workers: workerCount,
		logger:  logger,
	}
}

func (p *Pool) Start() {
	for i := 1; i <= p.workers; i++ {
		p.wg.Add(1)
		go p.runWorker(i)
	}
}

func (p *Pool) Wait() {
	p.wg.Wait()
}

func (p *Pool) runWorker(workerID int) {
	defer p.wg.Done()
	p.logger.Printf("worker %d started", workerID)

	// Ranging over the channel drains queued jobs after it is closed.
	for j := range p.manager.Queue() {
		if j == nil {
			continue
		}
		p.process(workerID, j)
	}

	p.logger.Printf("worker %d stopped", workerID)
}

func (p *Pool) process(workerID int, j *job.Job) {
	p.manager.Update(j.ID, func(current *job.Job) {
		current.Status = job.StatusProcessing
		current.Error = ""
	})

	p.logger.Printf("worker %d processing job %s", workerID, j.ID)

	var lastErr error
	totalAttempts := j.MaxRetries + 1
	for attempt := 1; attempt <= totalAttempts; attempt++ {
		p.manager.Update(j.ID, func(current *job.Job) {
			current.Status = job.StatusProcessing
			current.Attempts = attempt
			if attempt > 1 {
				current.Error = ""
			}
		})

		lastErr = execute(j, attempt)
		if lastErr == nil {
			p.manager.Update(j.ID, func(current *job.Job) {
				current.Status = job.StatusCompleted
				current.Error = ""
			})
			p.logger.Printf("worker %d completed job %s", workerID, j.ID)
			return
		}

		p.manager.Update(j.ID, func(current *job.Job) {
			current.Error = lastErr.Error()
		})
		p.logger.Printf("worker %d: job %s attempt %d/%d failed: %v",
			workerID, j.ID, attempt, totalAttempts, lastErr)

		if attempt < totalAttempts {
			time.Sleep(time.Duration(attempt) * 300 * time.Millisecond)
		}
	}

	p.manager.Update(j.ID, func(current *job.Job) {
		current.Status = job.StatusFailed
		if lastErr != nil {
			current.Error = lastErr.Error()
		}
	})
	p.logger.Printf("worker %d permanently failed job %s", workerID, j.ID)
}

// execute is a small stand-in for real work such as sending an email or
// generating a report. "fail_first_attempts" makes retry behavior testable.
func execute(j *job.Job, attempt int) error {
	time.Sleep(700 * time.Millisecond)

	if j.Type == "" {
		return errInvalidJobType
	}

	if raw, ok := j.Payload["fail_first_attempts"]; ok {
		if count, ok := numericValue(raw); ok && attempt <= count {
			return errSimulatedFailure
		}
	}

	return nil
}

type simpleError string

func (e simpleError) Error() string { return string(e) }

const (
	errInvalidJobType   = simpleError("job type is required")
	errSimulatedFailure = simpleError("simulated temporary failure")
)

func numericValue(value any) (int, bool) {
	switch v := value.(type) {
	case float64: // JSON numbers decode into float64 when using map[string]any.
		return int(v), true
	case int:
		return v, true
	case int64:
		return int(v), true
	default:
		return 0, false
	}
}
