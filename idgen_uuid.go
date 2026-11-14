package scheduler

import (
	"fmt"

	"github.com/google/uuid"
)

// UUIDGenerator is the default [IDGenerator] (UUID v4).
type UUIDGenerator struct{}

// NewUUIDGenerator returns a UUID-based [IDGenerator].
func NewUUIDGenerator() *UUIDGenerator {
	return &UUIDGenerator{}
}

// DefaultUUIDGenerator returns the system [IDGenerator] for scheduler/use registration.
func DefaultUUIDGenerator() any {
	return NewUUIDGenerator()
}

func (UUIDGenerator) markerSchedulerIDGenerator() {}

// NewID implements [IDGenerator].
func (UUIDGenerator) NewID() (string, error) {
	id, err := uuid.NewRandom()
	if err != nil {
		return "", fmt.Errorf("scheduler: job id: %w", err)
	}
	return id.String(), nil
}
