package scheduler

// Job is a unit of work stored in [Store].
type Job struct {
	ID      string
	Type    string
	Payload []byte
	Status  Status
	Err     string
}
