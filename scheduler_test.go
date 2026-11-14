package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type echoIn struct {
	Msg string `json:"msg"`
}

type slowIn struct{}

func newEchoHandler(runs *atomic.Int32) Handler {
	return Handle("echo", func(ctx context.Context, jobID string, p echoIn) error {
		_ = ctx
		_ = jobID
		runs.Add(1)
		if p.Msg == "boom" {
			return errors.New("echo boom")
		}
		return nil
	})
}

func newSlowHandler(started chan struct{}) Handler {
	return Handle("slow", func(ctx context.Context, jobID string, p slowIn) error {
		_ = jobID
		_ = p
		select {
		case <-started:
		default:
			close(started)
		}
		<-ctx.Done()
		return ctx.Err()
	})
}

func startScheduler(t *testing.T, handlers ...Handler) (*Scheduler, context.CancelFunc) {
	t.Helper()
	store := NewMemoryStore()
	s, err := newScheduler(store, handlers...)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := s.Start(ctx); err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		s.Wait()
	})
	return s, cancel
}

func waitStatus(t *testing.T, s *Scheduler, id string, want Status) Job {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		job, err := s.Status(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		if job.Status == want {
			return job
		}
		time.Sleep(5 * time.Millisecond)
	}
	job, _ := s.Status(context.Background(), id)
	t.Fatalf("timeout waiting for %s, last=%+v", want, job)
	return Job{}
}

func TestScheduler_twoHandlers_routeAndStatus(t *testing.T) {
	var runs atomic.Int32
	started := make(chan struct{})
	s, _ := startScheduler(t, newEchoHandler(&runs), newSlowHandler(started))

	id1, err := Submit(s, context.Background(), "echo", echoIn{Msg: "ok"})
	if err != nil {
		t.Fatal(err)
	}
	id2, err := Submit(s, context.Background(), "echo", echoIn{Msg: "boom"})
	if err != nil {
		t.Fatal(err)
	}

	done := waitStatus(t, s, id1, StatusDone)
	if done.Err != "" {
		t.Fatalf("done err=%q", done.Err)
	}
	failed := waitStatus(t, s, id2, StatusFailed)
	if failed.Err != "echo boom" {
		t.Fatalf("failed err=%q", failed.Err)
	}
	if runs.Load() != 2 {
		t.Fatalf("echo runs=%d", runs.Load())
	}

	id3, err := Submit(s, context.Background(), "slow", slowIn{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("slow handler did not start")
	}
	if err := s.Cancel(context.Background(), id3); err != nil {
		t.Fatal(err)
	}
	canceled := waitStatus(t, s, id3, StatusFailed)
	if canceled.Err != "canceled" {
		t.Fatalf("canceled err=%q", canceled.Err)
	}
}

func TestScheduler_restoreUnmarshalsTypedPayload(t *testing.T) {
	var got atomic.Value
	h := Handle("echo", func(ctx context.Context, jobID string, p echoIn) error {
		_ = ctx
		_ = jobID
		got.Store(p)
		return nil
	})
	store := NewMemoryStore()
	s, err := newScheduler(store, h)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); s.Wait() })

	raw, _ := json.Marshal(echoIn{Msg: "from-db"})
	if err := store.Put(Job{ID: "restored-1", Type: "echo", Payload: raw, Status: StatusQueued}); err != nil {
		t.Fatal(err)
	}
	s.signal()
	waitStatus(t, s, "restored-1", StatusDone)
	p, _ := got.Load().(echoIn)
	if p.Msg != "from-db" {
		t.Fatalf("got %+v", p)
	}
}

func TestScheduler_unknownType(t *testing.T) {
	var runs atomic.Int32
	s, _ := startScheduler(t, newEchoHandler(&runs))
	_, err := Submit(s, context.Background(), "missing", echoIn{})
	if err == nil {
		t.Fatal("expected unknown type error")
	}
}

func TestScheduler_cancelQueued(t *testing.T) {
	store := NewMemoryStore()
	var runs atomic.Int32
	s, err := newScheduler(store, newEchoHandler(&runs))
	if err != nil {
		t.Fatal(err)
	}
	id, err := Submit(s, context.Background(), "echo", echoIn{Msg: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Cancel(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	job, err := s.Status(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != StatusFailed || job.Err != "canceled" {
		t.Fatalf("got %+v", job)
	}
}

func TestScheduler_InjectDepsShape(t *testing.T) {
	s := &Scheduler{}
	deps := s.Deps()
	if len(deps) != 3 {
		t.Fatalf("deps len=%d", len(deps))
	}
	store := NewMemoryStore()
	var runs atomic.Int32
	handlers := []Handler{newEchoHandler(&runs), newSlowHandler(make(chan struct{}))}
	s.Inject([]any{store, NewUUIDGenerator(), handlers})

	id, err := Submit(s, context.Background(), "echo", echoIn{Msg: "z"})
	if err != nil {
		t.Fatal(err)
	}
	job, ok, err := store.Get(id)
	if err != nil || !ok || job.Type != "echo" {
		t.Fatalf("store get %+v ok=%v err=%v", job, ok, err)
	}
	var decoded echoIn
	if err := json.Unmarshal(job.Payload, &decoded); err != nil || decoded.Msg != "z" {
		t.Fatalf("payload=%s err=%v", job.Payload, err)
	}
}

type fixedIDGen struct{ id string }

func (f fixedIDGen) NewID() (string, error)    { return f.id, nil }
func (fixedIDGen) markerSchedulerIDGenerator() {}

func TestScheduler_customIDGenerator(t *testing.T) {
	store := NewMemoryStore()
	s := &Scheduler{}
	var runs atomic.Int32
	s.Inject([]any{store, fixedIDGen{id: "fixed-job-1"}, []Handler{newEchoHandler(&runs)}})
	id, err := Submit(s, context.Background(), "echo", echoIn{Msg: "z"})
	if err != nil {
		t.Fatal(err)
	}
	if id != "fixed-job-1" {
		t.Fatalf("id=%q", id)
	}
}

func Test_newScheduler_nilStore(t *testing.T) {
	_, err := newScheduler(nil)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestScheduler_StartTwice(t *testing.T) {
	var runs atomic.Int32
	s, err := newScheduler(NewMemoryStore(), newEchoHandler(&runs))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(ctx); err == nil {
		t.Fatal("expected second start error")
	}
	cancel()
	s.Wait()
}

func TestScheduler_nilStoreMethods(t *testing.T) {
	s := &Scheduler{}
	if _, err := s.SubmitRaw(context.Background(), "echo", nil); err == nil {
		t.Fatal("submit")
	}
	if _, err := s.Status(context.Background(), "x"); err == nil {
		t.Fatal("status")
	}
	if err := s.Cancel(context.Background(), "x"); err == nil {
		t.Fatal("cancel")
	}
	if err := s.Start(context.Background()); err == nil {
		t.Fatal("start")
	}
}

func TestScheduler_statusNotFound(t *testing.T) {
	var runs atomic.Int32
	s, _ := startScheduler(t, newEchoHandler(&runs))
	_, err := s.Status(context.Background(), "nope")
	if err == nil {
		t.Fatal("expected not found")
	}
}

func TestScheduler_cancelMissingAndTerminal(t *testing.T) {
	store := NewMemoryStore()
	var runs atomic.Int32
	s, err := newScheduler(store, newEchoHandler(&runs))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Cancel(context.Background(), "missing"); err == nil {
		t.Fatal("expected missing")
	}
	id, err := Submit(s, context.Background(), "echo", echoIn{Msg: "ok"})
	if err != nil {
		t.Fatal(err)
	}
	job, _, _ := store.Get(id)
	job.Status = StatusDone
	_ = store.Save(job)
	if err := s.Cancel(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	job.Status = StatusRunning
	_ = store.Save(job)
	if err := s.Cancel(context.Background(), id); err == nil {
		t.Fatal("expected not cancelable running without cancel func")
	}
}

func TestScheduler_executeUnknownHandlerType(t *testing.T) {
	store := NewMemoryStore()
	var runs atomic.Int32
	s, err := newScheduler(store, newEchoHandler(&runs))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); s.Wait() })

	if err := store.Put(Job{ID: "ghost1", Type: "ghost", Status: StatusQueued}); err != nil {
		t.Fatal(err)
	}
	s.signal()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		job, ok, err := store.Get("ghost1")
		if err != nil || !ok {
			t.Fatal(err)
		}
		if job.Status == StatusFailed {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("timeout")
}

func TestScheduler_InjectNilHandlerSkipped(t *testing.T) {
	s := &Scheduler{}
	var runs atomic.Int32
	s.Inject([]any{NewMemoryStore(), NewUUIDGenerator(), []Handler{nil, newEchoHandler(&runs)}})
	if _, err := Submit(s, context.Background(), "echo", echoIn{}); err != nil {
		t.Fatal(err)
	}
}

func TestDefaultMemoryStore(t *testing.T) {
	raw := DefaultMemoryStore()
	store, ok := raw.(*MemoryStore)
	if !ok || store == nil {
		t.Fatalf("got %T", raw)
	}
}

func TestDefaultScheduler(t *testing.T) {
	raw := DefaultScheduler()
	s, ok := raw.(*Scheduler)
	if !ok || s == nil {
		t.Fatalf("got %T", raw)
	}
	var runs atomic.Int32
	s.Inject([]any{NewMemoryStore(), NewUUIDGenerator(), []Handler{newEchoHandler(&runs)}})
	if _, err := Submit(s, context.Background(), "echo", echoIn{Msg: "x"}); err != nil {
		t.Fatal(err)
	}
}

func TestDefaultUUIDGenerator(t *testing.T) {
	raw := DefaultUUIDGenerator()
	g, ok := raw.(*UUIDGenerator)
	if !ok || g == nil {
		t.Fatalf("got %T", raw)
	}
	id, err := g.NewID()
	if err != nil || len(id) < 32 {
		t.Fatalf("id=%q err=%v", id, err)
	}
}

type errClaimStore struct {
	*MemoryStore
	fail atomic.Bool
}

func (e *errClaimStore) ClaimNext() (Job, bool, error) {
	if e.fail.Load() {
		return Job{}, false, errors.New("claim boom")
	}
	return e.MemoryStore.ClaimNext()
}

func TestScheduler_claimErrorBackoffThenOK(t *testing.T) {
	base := NewMemoryStore()
	store := &errClaimStore{MemoryStore: base}
	store.fail.Store(true)
	var runs atomic.Int32
	s, err := newScheduler(store, newEchoHandler(&runs))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); s.Wait() })

	id, err := Submit(s, context.Background(), "echo", echoIn{Msg: "x"})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	store.fail.Store(false)
	s.signal()
	waitStatus(t, s, id, StatusDone)
}

func TestMemoryStore_claimMissingQueuedID(t *testing.T) {
	s := NewMemoryStore()
	s.queued = append(s.queued, "missing")
	_, ok, err := s.ClaimNext()
	if ok || err == nil {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
}

func TestHandle_badJSON(t *testing.T) {
	h := Handle("echo", func(ctx context.Context, jobID string, p echoIn) error {
		return nil
	})
	err := h.Run(context.Background(), "id", []byte("{"))
	if err == nil {
		t.Fatal("expected unmarshal error")
	}
}
