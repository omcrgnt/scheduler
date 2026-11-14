package scheduler

// Store persists job records and supports claim for the worker.
// Sealed like logger.Output: implementations live in this module
// (default memory; durable backends can be added later in-tree).
type Store interface {
	// Put inserts a new job (typically StatusQueued).
	Put(job Job) error
	// ClaimNext atomically moves the oldest queued job to running.
	// ok=false when the queue is empty.
	ClaimNext() (job Job, ok bool, err error)
	// Save updates an existing job by ID.
	Save(job Job) error
	// Get returns a job by ID.
	Get(id string) (job Job, ok bool, err error)

	markerSchedulerStore()
}
