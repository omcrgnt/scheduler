package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Scheduler queues jobs and runs matching [Handler]s one at a time.
type Scheduler struct {
	store    Store
	ids      IDGenerator
	handlers map[string]Handler

	mu       sync.Mutex
	cancels  map[string]context.CancelFunc
	wake     chan struct{}
	workerWG sync.WaitGroup
	started  bool
}

// DefaultScheduler returns the system [Scheduler] resource for scheduler/use registration.
// Store and handlers are wired later by sdi via [Scheduler.Deps]/[Scheduler.Inject].
func DefaultScheduler() any {
	return &Scheduler{}
}

// newScheduler wires a scheduler for in-package tests (UUID ids by default).
// Apps use [DefaultScheduler] + sdi Inject, not this helper.
func newScheduler(store Store, handlers ...Handler) (*Scheduler, error) {
	if store == nil {
		return nil, fmt.Errorf("scheduler: store is nil")
	}
	s := &Scheduler{}
	s.Inject([]any{store, NewUUIDGenerator(), handlers})
	if s.store == nil {
		return nil, fmt.Errorf("scheduler: store not injected")
	}
	if s.ids == nil {
		return nil, fmt.Errorf("scheduler: id generator not injected")
	}
	return s, nil
}

// Deps declares sdi dependencies: one [Store], one [IDGenerator], many [Handler].
func (s *Scheduler) Deps() []any {
	return []any{(*Store)(nil), (*IDGenerator)(nil), ([]Handler)(nil)}
}

// Inject receives resolved [Store], [IDGenerator] and [][Handler] from sdi.
func (s *Scheduler) Inject(args []any) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.handlers == nil {
		s.handlers = make(map[string]Handler)
	}
	if s.cancels == nil {
		s.cancels = make(map[string]context.CancelFunc)
	}
	if s.wake == nil {
		s.wake = make(chan struct{}, 1)
	}

	for _, arg := range args {
		switch v := arg.(type) {
		case Store:
			s.store = v
		case IDGenerator:
			s.ids = v
		case []Handler:
			for _, h := range v {
				if h == nil {
					continue
				}
				s.handlers[h.JobType()] = h
			}
		}
	}
}

// SubmitRaw enqueues a pre-encoded payload blob for jobType.
// Prefer [Submit] so the payload type stays tied to [Handle].
func (s *Scheduler) SubmitRaw(ctx context.Context, jobType string, payload []byte) (string, error) {
	_ = ctx
	s.mu.Lock()
	_, ok := s.handlers[jobType]
	store := s.store
	ids := s.ids
	s.mu.Unlock()
	if store == nil {
		return "", fmt.Errorf("scheduler: store is nil")
	}
	if ids == nil {
		return "", fmt.Errorf("scheduler: id generator is nil")
	}
	if !ok {
		return "", fmt.Errorf("scheduler: unknown job type %q", jobType)
	}

	id, err := ids.NewID()
	if err != nil {
		return "", err
	}
	job := Job{
		ID:      id,
		Type:    jobType,
		Payload: append([]byte(nil), payload...),
		Status:  StatusQueued,
	}
	if err := store.Put(job); err != nil {
		return "", err
	}
	s.signal()
	return id, nil
}

// Status returns the current job snapshot.
func (s *Scheduler) Status(ctx context.Context, jobID string) (Job, error) {
	_ = ctx
	s.mu.Lock()
	store := s.store
	s.mu.Unlock()
	if store == nil {
		return Job{}, fmt.Errorf("scheduler: store is nil")
	}
	job, ok, err := store.Get(jobID)
	if err != nil {
		return Job{}, err
	}
	if !ok {
		return Job{}, fmt.Errorf("scheduler: job %q not found", jobID)
	}
	return job, nil
}

// Cancel requests cancellation of a running job, or marks a queued job failed.
func (s *Scheduler) Cancel(ctx context.Context, jobID string) error {
	_ = ctx
	s.mu.Lock()
	store := s.store
	cancel, running := s.cancels[jobID]
	s.mu.Unlock()
	if store == nil {
		return fmt.Errorf("scheduler: store is nil")
	}

	if running {
		cancel()
		return nil
	}

	job, ok, err := store.Get(jobID)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("scheduler: job %q not found", jobID)
	}
	switch job.Status {
	case StatusQueued:
		job.Status = StatusFailed
		job.Err = "canceled"
		return store.Save(job)
	case StatusDone, StatusFailed:
		return nil
	default:
		return fmt.Errorf("scheduler: job %q status %s is not cancelable", jobID, job.Status)
	}
}

// Start runs the single worker until ctx is canceled.
// Safe to call once; subsequent calls return an error.
func (s *Scheduler) Start(ctx context.Context) error {
	s.mu.Lock()
	if s.store == nil {
		s.mu.Unlock()
		return fmt.Errorf("scheduler: store is nil")
	}
	if s.started {
		s.mu.Unlock()
		return fmt.Errorf("scheduler: already started")
	}
	s.started = true
	s.workerWG.Add(1)
	s.mu.Unlock()

	go func() {
		defer s.workerWG.Done()
		s.loop(ctx)
	}()
	return nil
}

// Wait blocks until the worker goroutine exits (after Start ctx cancel).
func (s *Scheduler) Wait() {
	s.workerWG.Wait()
}

func (s *Scheduler) loop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		job, ok, err := s.store.ClaimNext()
		if err != nil {
			// transient store error: back off briefly
			select {
			case <-ctx.Done():
				return
			case <-time.After(10 * time.Millisecond):
			}
			continue
		}
		if !ok {
			select {
			case <-ctx.Done():
				return
			case <-s.wake:
			case <-time.After(50 * time.Millisecond):
			}
			continue
		}
		s.execute(ctx, job)
	}
}

func (s *Scheduler) execute(parent context.Context, job Job) {
	s.mu.Lock()
	h := s.handlers[job.Type]
	runCtx, cancel := context.WithCancel(parent)
	s.cancels[job.ID] = cancel
	s.mu.Unlock()
	defer func() {
		cancel()
		s.mu.Lock()
		delete(s.cancels, job.ID)
		s.mu.Unlock()
	}()

	if h == nil {
		job.Status = StatusFailed
		job.Err = fmt.Sprintf("unknown job type %q", job.Type)
		_ = s.store.Save(job)
		return
	}

	err := h.Run(runCtx, job.ID, job.Payload)
	if err != nil {
		job.Status = StatusFailed
		if errors.Is(err, context.Canceled) || runCtx.Err() != nil {
			job.Err = "canceled"
		} else {
			job.Err = err.Error()
		}
	} else {
		job.Status = StatusDone
		job.Err = ""
	}
	_ = s.store.Save(job)
}

func (s *Scheduler) signal() {
	s.mu.Lock()
	wake := s.wake
	s.mu.Unlock()
	if wake == nil {
		return
	}
	select {
	case wake <- struct{}{}:
	default:
	}
}

