// Package saga implements synchronous sagas with deterministic rollback.
//
// A saga is a sequence of steps, each with a forward action and an optional
// compensation. Steps execute in order; if any step fails, every successful
// step's compensation runs in reverse order. This gives "all-or-nothing"
// semantics across services that don't share a transaction.
//
// Design choices:
//
//   - Synchronous orchestration. The caller blocks until the saga either
//     completes or finishes rolling back. This is the right model for
//     request-scoped provisioning where the client wants a definitive answer.
//
//   - Compensation runs even when the original context is cancelled. We
//     re-derive the rollback context with [context.WithoutCancel] so that a
//     disconnected client can't leave dangling resources. A configurable
//     timeout caps how long rollback may take.
//
//   - Errors aggregate. If multiple compensations fail, you get all of them
//     via [errors.Join] rather than just the first.
//
//   - Idempotency is the step author's job. The library makes rollback
//     deterministic; making your "release MSISDN" call safe to invoke twice
//     is on you.
//
// Example:
//
//	s := saga.New[*Order]()
//	s.Step(reserveStock, releaseStock)
//	s.Step(chargeCard,   refundCard)
//	s.Step(shipOrder,    nil)        // last step needs no compensation
//	if err := s.Run(ctx, order); err != nil { ... }
package saga

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Action is a forward step in a saga. It may mutate the state value.
type Action[T any] func(ctx context.Context, state T) error

// Compensation reverses a successful Action. A nil Compensation means the
// step has nothing to undo (typical for the final step or for read-only steps).
type Compensation[T any] func(ctx context.Context, state T) error

// Saga is a typed, ordered sequence of steps over a shared state value.
// The zero value is not usable; construct one with [New].
type Saga[T any] struct {
	steps           []step[T]
	rollbackTimeout time.Duration
}

type step[T any] struct {
	do   Action[T]
	undo Compensation[T]
	name string
}

// New returns an empty saga.
func New[T any]() *Saga[T] {
	return &Saga[T]{rollbackTimeout: 30 * time.Second}
}

// Step appends a forward action and its compensation. compensation may be nil.
func (s *Saga[T]) Step(do Action[T], undo Compensation[T]) *Saga[T] {
	return s.NamedStep(fmt.Sprintf("step-%d", len(s.steps)+1), do, undo)
}

// NamedStep is like [Step] but attaches a human-readable name used in error
// messages. Useful for tracing across logs.
func (s *Saga[T]) NamedStep(name string, do Action[T], undo Compensation[T]) *Saga[T] {
	s.steps = append(s.steps, step[T]{do: do, undo: undo, name: name})
	return s
}

// WithRollbackTimeout sets the maximum total wall-clock time allowed for the
// rollback phase. Zero or negative disables the timeout. Default: 30s.
func (s *Saga[T]) WithRollbackTimeout(d time.Duration) *Saga[T] {
	s.rollbackTimeout = d
	return s
}

// StepError is returned when a forward step fails.
// Cause is the original error; Step is the failing step's name.
type StepError struct {
	Step  string
	Cause error
}

func (e *StepError) Error() string { return fmt.Sprintf("saga step %q: %v", e.Step, e.Cause) }
func (e *StepError) Unwrap() error { return e.Cause }

// RollbackError is joined with [StepError] when one or more compensations
// also fail. Each entry identifies the step whose compensation errored.
type RollbackError struct {
	Step  string
	Cause error
}

func (e *RollbackError) Error() string {
	return fmt.Sprintf("saga rollback %q: %v", e.Step, e.Cause)
}
func (e *RollbackError) Unwrap() error { return e.Cause }

// Run executes the saga. If a step fails, every previously-completed step's
// compensation runs in reverse order. The returned error wraps the original
// step error and any rollback errors.
//
// Compensation runs against a context derived with [context.WithoutCancel]
// from ctx, capped by the saga's rollback timeout. This means rollback will
// proceed even if ctx is already cancelled or its deadline has passed.
func (s *Saga[T]) Run(ctx context.Context, state T) error {
	completed := make([]int, 0, len(s.steps))

	for i, st := range s.steps {
		if err := st.do(ctx, state); err != nil {
			stepErr := &StepError{Step: st.name, Cause: err}
			rbErr := s.rollback(ctx, state, completed)
			if rbErr != nil {
				return errors.Join(stepErr, rbErr)
			}
			return stepErr
		}
		completed = append(completed, i)
	}
	return nil
}

func (s *Saga[T]) rollback(ctx context.Context, state T, completed []int) error {
	rbCtx := context.WithoutCancel(ctx)
	if s.rollbackTimeout > 0 {
		var cancel context.CancelFunc
		rbCtx, cancel = context.WithTimeout(rbCtx, s.rollbackTimeout)
		defer cancel()
	}

	var errs []error
	for i := len(completed) - 1; i >= 0; i-- {
		idx := completed[i]
		undo := s.steps[idx].undo
		if undo == nil {
			continue
		}
		if err := undo(rbCtx, state); err != nil {
			errs = append(errs, &RollbackError{Step: s.steps[idx].name, Cause: err})
		}
	}
	if len(errs) == 0 {
		return nil
	}
	return errors.Join(errs...)
}
