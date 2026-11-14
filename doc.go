/*
Package scheduler provides an in-process job queue with pluggable [Store],
[IDGenerator], and multi-[Handler] routing.

# Wiring (sdi)

[Scheduler] depends on one [Store], one [IDGenerator], and zero-or-more [Handler]s:

	Deps: (*Store)(nil), (*IDGenerator)(nil), ([]Handler)(nil)

Blank-import [github.com/omcrgnt/scheduler/use] to register
[DefaultScheduler], [DefaultMemoryStore], and [DefaultUUIDGenerator] via
unique.MustAddReplaceable (same idea as logger/use: self + default deps).
Override Store / IDGenerator / Scheduler with unique.Add before Resolve.

# Typed payload ↔ JobType

Use [Handle] and [Submit] so each job name owns a concrete payload type T:

	h := scheduler.Handle("echo", func(ctx context.Context, id string, p EchoIn) error { ... })
	id, err := scheduler.Submit(s, ctx, "echo", EchoIn{Msg: "hi"})

[Store] keeps only JSON []byte. On claim or restore, the same Handler
unmarshals back into T by JobType. The store never needs to know T.
*/
package scheduler
