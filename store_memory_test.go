package scheduler

import "testing"

func TestMemoryStore_PutClaimSaveGet(t *testing.T) {
	t.Parallel()
	s := NewMemoryStore()

	job := Job{ID: "a", Type: "echo", Payload: []byte("x"), Status: StatusQueued}
	if err := s.Put(job); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(job); err == nil {
		t.Fatal("expected duplicate put error")
	}

	got, ok, err := s.ClaimNext()
	if err != nil || !ok {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}
	if got.Status != StatusRunning || got.ID != "a" {
		t.Fatalf("claim got %+v", got)
	}

	_, ok, err = s.ClaimNext()
	if err != nil || ok {
		t.Fatalf("expected empty queue, ok=%v err=%v", ok, err)
	}

	got.Status = StatusDone
	if err := s.Save(got); err != nil {
		t.Fatal(err)
	}
	loaded, ok, err := s.Get("a")
	if err != nil || !ok || loaded.Status != StatusDone {
		t.Fatalf("get %+v ok=%v err=%v", loaded, ok, err)
	}
}

func TestMemoryStore_emptyID(t *testing.T) {
	t.Parallel()
	s := NewMemoryStore()
	if err := s.Put(Job{Status: StatusQueued}); err == nil {
		t.Fatal("expected empty id error")
	}
	if err := s.Save(Job{ID: "", Status: StatusDone}); err == nil {
		t.Fatal("expected empty id error on save")
	}
	if err := s.Save(Job{ID: "missing", Status: StatusDone}); err == nil {
		t.Fatal("expected unknown job error")
	}
	_, ok, err := s.Get("nope")
	if err != nil || ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
}
