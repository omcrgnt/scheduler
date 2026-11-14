package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
)

// Handler executes jobs of a single JobType.
// Not sealed: other packages register handlers for sdi many-injection.
//
// Prefer [Handle] to bind a concrete payload type T: JSON marshal on submit
// and unmarshal on run/restore are captured with that T via JobType name.
type Handler interface {
	JobType() string
	// Run receives the store blob (JSON for handlers from [Handle]).
	Run(ctx context.Context, jobID string, payload []byte) error
}

// Func is a typed job runner used with [Handle].
type Func[T any] func(ctx context.Context, jobID string, payload T) error

// Handle binds jobType to a typed runner.
// Submit via [Submit]; the store keeps JSON []byte; on claim/restore
// the same handler unmarshals back into T.
func Handle[T any](jobType string, fn Func[T]) Handler {
	return &jsonHandler[T]{jobType: jobType, fn: fn}
}

type jsonHandler[T any] struct {
	jobType string
	fn      Func[T]
}

func (h *jsonHandler[T]) JobType() string { return h.jobType }

func (h *jsonHandler[T]) Run(ctx context.Context, jobID string, raw []byte) error {
	var payload T
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &payload); err != nil {
			return fmt.Errorf("scheduler: unmarshal %q: %w", h.jobType, err)
		}
	}
	return h.fn(ctx, jobID, payload)
}

// Submit marshals payload as JSON and enqueues it under jobType.
// jobType must match a registered [Handler] (typically from [Handle]).
func Submit[T any](s *Scheduler, ctx context.Context, jobType string, payload T) (string, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("scheduler: marshal %q: %w", jobType, err)
	}
	return s.SubmitRaw(ctx, jobType, raw)
}
