# scheduler — developer guide

Status: draft. Generated for org-wide developer automation; review before turning this into a PR.

## Purpose

In-process job queue: a single worker pulls jobs from the `Store` and executes them through registered `Handler`s, routing by `JobType`. Payloads are JSON bytes; typed jobs use generic `Handle`/`Submit` helpers. `Store` and `IDGenerator` are pluggable via sealed interfaces — replace them through DI.

## Core types

| Entity | Role |
| --- | --- |
| `Job` | job record: `ID`, `Type string`, `Payload []byte`, `Status`, `Err string` |
| `Status` | job status constants: `StatusQueued`, `StatusRunning`, `StatusDone`, `StatusFailed` |
| `Store` (sealed) | persistence port: `Put`, `ClaimNext`, `Save`, `Get`; private marker restricts implementations to this module |
| `IDGenerator` (sealed) | ID port: `NewID`; private marker restricts implementations to this module |
| `Handler` (open) | handler port: `JobType() string`, `Run(ctx, jobID, payload []byte) error`; external packages register handlers |
| `MemoryStore` | default in-memory store (map + FIFO slice, mutex-guarded) |
| `UUIDGenerator` | default ID generator (UUID v4 via `google/uuid`) |
| `Scheduler` | job queue orchestrator: `Deps`, `Inject`, `SubmitRaw`, `Status`, `Cancel`, `Start`, `Wait` |
| package-level helpers | generic helpers: `Handle[T]`, `Submit[T]`, `Func[T]` |
| `scheduler/use` | blank-import entrypoint: registers `DefaultScheduler`, `DefaultMemoryStore`, `DefaultUUIDGenerator` in `unique.Global` |

## Usage

Register defaults at the composition root:

```go
import _ "github.com/omcrgnt/scheduler/use"
```

Declare the scheduler as a dependency in your catalog or component:

```go
func (s *Service) Deps() []any {
    return []any{(*scheduler.Scheduler)(nil)}
}
```

Register a typed handler for a job type:

```go
h := scheduler.Handle("echo", func(ctx context.Context, id string, p EchoIn) error {
    fmt.Println(p.Message)
    return nil
})
```

Submit a job through DI:

```go
id, err := scheduler.Submit(sch, ctx, "echo", EchoIn{Message: "hello"})
```

Start the worker loop:

```go
err := sch.Start(ctx)
// call sch.Wait() during shutdown to block until the worker exits
```

Replace the default resource before `Resolve` (e.g., register an alternative implementation):

```go
unique.Global().Add(altStore) // replace the default Store resource before Resolve
```

## Rules

1. The scheduler runs one worker; jobs execute sequentially in FIFO order.
2. Replace `Store`/`IDGenerator` through the registered defaults: register a `MemoryStore`/`UUIDGenerator`-compatible resource via `unique.Global().Add` before Resolve.
3. Register each `Handler` as a separate resource (many-injection); registration order matters.
4. The `jobType` string must be registered before `Submit` or `SubmitRaw`; unknown job types are rejected at Submit (error) and marked `StatusFailed` at execution.
5. Payloads are JSON-encoded; the `Store` sees raw bytes and is type-agnostic.
6. Durable queues are not implemented yet; `MemoryStore` is process-local and does not survive restart.
7. `Cancel` is idempotent for jobs already in `Done` or `Failed` state.
8. `Start` launches the worker loop; `Wait` blocks until the worker exits (call it during shutdown).

## Integration

- Depends on `res/unique` for registration: `unique.Global().Add(v)` (via `MustAddReplaceable` in `scheduler/use`) before `sdi.Resolve`.
- Wired through `sdi`: `Scheduler` injects one `*Store`, one `*IDGenerator`, and many `[]Handler`.
- `Start` launches the worker loop; `Wait` blocks until the worker exits (call it during shutdown).
- Requires `omcrgnt/res v0.22.0` and `google/uuid v1.6.0`.