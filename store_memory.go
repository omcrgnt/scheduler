package scheduler

import (
	"fmt"
	"sync"
)

// MemoryStore is the default process-local [Store].
type MemoryStore struct {
	mu     sync.Mutex
	jobs   map[string]Job
	queued []string
}

// NewMemoryStore returns an empty in-memory store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{jobs: make(map[string]Job)}
}

// DefaultMemoryStore returns the system [Store] for scheduler/use registration.
func DefaultMemoryStore() any {
	return NewMemoryStore()
}

func (s *MemoryStore) markerSchedulerStore() {}

// Put implements [Store].
func (s *MemoryStore) Put(job Job) error {
	if job.ID == "" {
		return fmt.Errorf("scheduler: empty job id")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.jobs[job.ID]; exists {
		return fmt.Errorf("scheduler: job %q already exists", job.ID)
	}
	s.jobs[job.ID] = job
	if job.Status == StatusQueued {
		s.queued = append(s.queued, job.ID)
	}
	return nil
}

// ClaimNext implements [Store].
func (s *MemoryStore) ClaimNext() (Job, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.queued) == 0 {
		return Job{}, false, nil
	}
	id := s.queued[0]
	s.queued = s.queued[1:]
	job, ok := s.jobs[id]
	if !ok {
		return Job{}, false, fmt.Errorf("scheduler: missing job %q in queue", id)
	}
	job.Status = StatusRunning
	job.Err = ""
	s.jobs[id] = job
	return job, true, nil
}

// Save implements [Store].
func (s *MemoryStore) Save(job Job) error {
	if job.ID == "" {
		return fmt.Errorf("scheduler: empty job id")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.jobs[job.ID]; !ok {
		return fmt.Errorf("scheduler: unknown job %q", job.ID)
	}
	s.jobs[job.ID] = job
	return nil
}

// Get implements [Store].
func (s *MemoryStore) Get(id string) (Job, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.jobs[id]
	return job, ok, nil
}
