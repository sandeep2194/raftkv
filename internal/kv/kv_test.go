package kv

import "testing"

func str(s string) *string { return &s }

func TestCommands(t *testing.T) {
	s := New()
	if r := s.Apply(Command{Op: OpPut, Key: "a", Value: "1"}); !r.Found {
		t.Fatalf("put: %+v", r)
	}
	if r := s.Get("a"); !r.Found || r.Value != "1" {
		t.Fatalf("get: %+v", r)
	}
	if r := s.Apply(Command{Op: OpCAS, Key: "a", Expect: str("2"), Value: "9"}); r.Swapped || r.Value != "1" {
		t.Fatalf("cas with wrong expectation must not swap: %+v", r)
	}
	if r := s.Apply(Command{Op: OpCAS, Key: "a", Expect: str("1"), Value: "2"}); !r.Swapped {
		t.Fatalf("cas with right expectation must swap: %+v", r)
	}
	if r := s.Apply(Command{Op: OpCAS, Key: "b", Value: "x"}); !r.Swapped {
		t.Fatalf("cas on absent key with nil expectation must create it: %+v", r)
	}
	if r := s.Apply(Command{Op: OpCAS, Key: "b", Value: "y"}); r.Swapped {
		t.Fatalf("cas expecting absent on a present key must fail: %+v", r)
	}
	if r := s.Apply(Command{Op: OpDelete, Key: "a"}); !r.Found {
		t.Fatalf("delete of present key: %+v", r)
	}
	if r := s.Apply(Command{Op: OpDelete, Key: "a"}); r.Found {
		t.Fatalf("delete of absent key: %+v", r)
	}
}

func TestRetriedRequestAppliesOnce(t *testing.T) {
	s := New()
	cas := Command{Op: OpCAS, Key: "n", Value: "1", ClientID: "c", Seq: 1}
	first := s.Apply(cas)
	if !first.Swapped {
		t.Fatalf("first apply: %+v", first)
	}
	s.Apply(Command{Op: OpPut, Key: "n", Value: "other"})
	if again := s.Apply(cas); again != first {
		t.Fatalf("a retry must return the original result, got %+v want %+v", again, first)
	}
	if got := s.Get("n"); got.Value != "other" {
		t.Fatalf("a retry must not be applied again, n=%q", got.Value)
	}
	s.Apply(Command{Op: OpPut, Key: "m", Value: "v", ClientID: "c", Seq: 2})
	if late := s.Apply(cas); !late.Stale {
		t.Fatalf("a request older than the client's latest must be reported stale: %+v", late)
	}
}

func TestSnapshotRoundTripKeepsSessions(t *testing.T) {
	s := New()
	s.Apply(Command{Op: OpPut, Key: "a", Value: "1", ClientID: "c", Seq: 4})
	b, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	r := New()
	if err := r.Restore(b); err != nil {
		t.Fatal(err)
	}
	if got := r.Get("a"); got.Value != "1" {
		t.Fatalf("data lost: %+v", got)
	}
	if res := r.Apply(Command{Op: OpPut, Key: "a", Value: "2", ClientID: "c", Seq: 4}); res.Value != "1" {
		t.Fatalf("de-duplication state lost across a snapshot: %+v", res)
	}
}

func TestDecodeRejectsUnknownOp(t *testing.T) {
	if _, err := Decode([]byte(`{"op":"frob","key":"a"}`)); err == nil {
		t.Fatal("unknown op accepted")
	}
}
