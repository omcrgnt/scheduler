package scheduler

// IDGenerator creates job identifiers for [Scheduler.Submit].
// Sealed like [Store]: default UUID lives in this module; apps can replace via unique.Add.
type IDGenerator interface {
	NewID() (string, error)
	markerSchedulerIDGenerator()
}
