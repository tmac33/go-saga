// Package example shows go-saga used for a tiny provisioning workflow.
//
// Each step in production would be a real RPC call. Here they're plain
// functions that mutate a struct, but the rollback semantics are the same.
package example

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/tmac33/go-saga"
)

type Subscription struct {
	MSISDN     string
	OCSAccount string
	SIMActive  bool
	logs       []string
}

func (s *Subscription) log(msg string) { s.logs = append(s.logs, msg) }

func reserveMSISDN(_ context.Context, s *Subscription) error {
	s.MSISDN = "027-555-0100"
	s.log("reserve msisdn")
	return nil
}
func releaseMSISDN(_ context.Context, s *Subscription) error {
	s.MSISDN = ""
	s.log("release msisdn")
	return nil
}

func createOCSAccount(_ context.Context, s *Subscription) error {
	s.OCSAccount = "ocs-42"
	s.log("create ocs")
	return nil
}
func deleteOCSAccount(_ context.Context, s *Subscription) error {
	s.OCSAccount = ""
	s.log("delete ocs")
	return nil
}

func TestProvisioning_RollsBackOnSimFailure(t *testing.T) {
	sub := &Subscription{}
	err := saga.New[*Subscription]().
		NamedStep("reserve-msisdn", reserveMSISDN, releaseMSISDN).
		NamedStep("create-ocs", createOCSAccount, deleteOCSAccount).
		NamedStep("activate-sim",
			func(_ context.Context, s *Subscription) error {
				s.log("activate sim attempt")
				return errors.New("SIM activation timed out")
			}, nil).
		Run(context.Background(), sub)

	if err == nil {
		t.Fatal("expected provisioning error")
	}
	if sub.MSISDN != "" || sub.OCSAccount != "" || sub.SIMActive {
		t.Errorf("expected full rollback, got %+v", sub)
	}

	want := []string{
		"reserve msisdn", "create ocs", "activate sim attempt",
		"delete ocs", "release msisdn",
	}
	if fmt.Sprint(sub.logs) != fmt.Sprint(want) {
		t.Errorf("log order:\n got:  %v\n want: %v", sub.logs, want)
	}
}
