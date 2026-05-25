package saga

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

type orderState struct {
	stockReserved bool
	cardCharged   bool
	shipped       bool
	releaseCalls  int
	refundCalls   int
}

func TestSaga_HappyPath(t *testing.T) {
	st := &orderState{}
	err := New[*orderState]().
		Step(func(_ context.Context, s *orderState) error { s.stockReserved = true; return nil },
			func(_ context.Context, s *orderState) error { s.releaseCalls++; return nil }).
		Step(func(_ context.Context, s *orderState) error { s.cardCharged = true; return nil },
			func(_ context.Context, s *orderState) error { s.refundCalls++; return nil }).
		Step(func(_ context.Context, s *orderState) error { s.shipped = true; return nil }, nil).
		Run(context.Background(), st)

	if err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
	if !st.shipped {
		t.Error("expected shipped=true")
	}
	if st.releaseCalls != 0 || st.refundCalls != 0 {
		t.Errorf("compensations should not fire on success, got release=%d refund=%d", st.releaseCalls, st.refundCalls)
	}
}

func TestSaga_RollsBackInReverseOrder(t *testing.T) {
	var order []string
	st := &orderState{}
	wantErr := errors.New("ship failed")

	err := New[*orderState]().
		NamedStep("reserve",
			func(_ context.Context, _ *orderState) error { order = append(order, "do:reserve"); return nil },
			func(_ context.Context, _ *orderState) error { order = append(order, "undo:reserve"); return nil }).
		NamedStep("charge",
			func(_ context.Context, _ *orderState) error { order = append(order, "do:charge"); return nil },
			func(_ context.Context, _ *orderState) error { order = append(order, "undo:charge"); return nil }).
		NamedStep("ship",
			func(_ context.Context, _ *orderState) error { order = append(order, "do:ship"); return wantErr },
			nil).
		Run(context.Background(), st)

	if !errors.Is(err, wantErr) {
		t.Fatalf("expected wantErr, got %v", err)
	}

	want := []string{"do:reserve", "do:charge", "do:ship", "undo:charge", "undo:reserve"}
	if !equalSlices(order, want) {
		t.Errorf("execution order:\n got:  %v\n want: %v", order, want)
	}

	var stepErr *StepError
	if !errors.As(err, &stepErr) {
		t.Fatalf("expected StepError in chain, got %T", err)
	}
	if stepErr.Step != "ship" {
		t.Errorf("StepError.Step = %q, want %q", stepErr.Step, "ship")
	}
}

func TestSaga_AggregatesRollbackErrors(t *testing.T) {
	stepFail := errors.New("ship failed")
	undo1Fail := errors.New("release failed")
	undo2Fail := errors.New("refund failed")

	err := New[*orderState]().
		NamedStep("reserve",
			func(context.Context, *orderState) error { return nil },
			func(context.Context, *orderState) error { return undo1Fail }).
		NamedStep("charge",
			func(context.Context, *orderState) error { return nil },
			func(context.Context, *orderState) error { return undo2Fail }).
		NamedStep("ship",
			func(context.Context, *orderState) error { return stepFail }, nil).
		Run(context.Background(), &orderState{})

	for _, target := range []error{stepFail, undo1Fail, undo2Fail} {
		if !errors.Is(err, target) {
			t.Errorf("expected error chain to contain %v, got %v", target, err)
		}
	}
}

func TestSaga_RollbackRunsAfterContextCancel(t *testing.T) {
	st := &orderState{}
	ctx, cancel := context.WithCancel(context.Background())

	err := New[*orderState]().
		Step(func(_ context.Context, s *orderState) error { s.stockReserved = true; return nil },
			func(_ context.Context, s *orderState) error { s.releaseCalls++; return nil }).
		Step(func(_ context.Context, _ *orderState) error {
			cancel() // simulate client disconnect mid-saga
			return errors.New("network blip")
		}, nil).
		Run(ctx, st)

	if err == nil {
		t.Fatal("expected error")
	}
	if st.releaseCalls != 1 {
		t.Errorf("rollback must run despite ctx cancel; release calls = %d", st.releaseCalls)
	}
}

func TestSaga_RollbackTimeoutCapsTotalDuration(t *testing.T) {
	s := New[*orderState]().WithRollbackTimeout(50 * time.Millisecond)
	stepErr := errors.New("boom")

	err := s.
		Step(func(context.Context, *orderState) error { return nil },
			func(ctx context.Context, _ *orderState) error {
				select {
				case <-time.After(500 * time.Millisecond):
					return errors.New("undo finished")
				case <-ctx.Done():
					return ctx.Err()
				}
			}).
		Step(func(context.Context, *orderState) error { return stepErr }, nil).
		Run(context.Background(), &orderState{})

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expected DeadlineExceeded in chain, got %v", err)
	}
	var rbErr *RollbackError
	if !errors.As(err, &rbErr) {
		t.Errorf("expected RollbackError in chain, got %v", err)
	}
}

func TestSaga_NoSteps(t *testing.T) {
	if err := New[*orderState]().Run(context.Background(), &orderState{}); err != nil {
		t.Errorf("empty saga should succeed, got %v", err)
	}
}

func TestSaga_NilCompensationSkipped(t *testing.T) {
	calls := 0
	err := New[*orderState]().
		Step(func(context.Context, *orderState) error { return nil }, nil).
		Step(func(context.Context, *orderState) error { calls++; return nil },
			func(context.Context, *orderState) error { calls++; return nil }).
		Step(func(context.Context, *orderState) error { return errors.New("fail") }, nil).
		Run(context.Background(), &orderState{})

	if err == nil {
		t.Fatal("expected error")
	}
	if calls != 2 { // do + undo of step 2 only
		t.Errorf("expected 2 calls, got %d", calls)
	}
}

func equalSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Example demonstrates a 3-step provisioning saga with deterministic rollback.
func ExampleSaga() {
	type Order struct {
		StockReserved bool
		CardCharged   bool
	}

	o := &Order{}
	err := New[*Order]().
		NamedStep("reserve-stock",
			func(_ context.Context, o *Order) error { o.StockReserved = true; return nil },
			func(_ context.Context, o *Order) error { o.StockReserved = false; return nil }).
		NamedStep("charge-card",
			func(_ context.Context, o *Order) error { return errors.New("card declined") }, nil).
		Run(context.Background(), o)

	fmt.Println("err:", err)
	fmt.Println("StockReserved:", o.StockReserved)
	// Output:
	// err: saga step "charge-card": card declined
	// StockReserved: false
}
