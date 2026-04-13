package sagabox

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestOrchestratorCompletesSaga(t *testing.T) {
	ctx := context.Background()
	repo := NewMemoryRepository()
	orchestrator := NewOrchestrator(repo)
	var calls []string

	if err := orchestrator.Register(Definition{
		Type: "signup",
		Steps: []Step{
			{Name: "profile", Execute: recordCall(&calls, "profile")},
			{Name: "welcome", Execute: recordCall(&calls, "welcome")},
		},
	}); err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	state, err := orchestrator.Create(ctx, "signup", map[string]any{"user_id": "user-1"})
	if err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	state, err = orchestrator.Execute(ctx, state.ID)
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}

	if state.Status != StatusCompleted {
		t.Fatalf("expected completed, got %s", state.Status)
	}
	if !reflect.DeepEqual(calls, []string{"profile", "welcome"}) {
		t.Fatalf("unexpected call order: %+v", calls)
	}
	if !reflect.DeepEqual(state.CompletedSteps, []int{0, 1}) {
		t.Fatalf("unexpected completed steps: %+v", state.CompletedSteps)
	}
}

func TestOrchestratorCompensatesCompletedStepsInReverse(t *testing.T) {
	ctx := context.Background()
	repo := NewMemoryRepository()
	orchestrator := NewOrchestrator(repo)
	var calls []string

	if err := orchestrator.Register(Definition{
		Type: "order",
		Steps: []Step{
			{
				Name:       "reserve",
				Execute:    recordCall(&calls, "reserve"),
				Compensate: recordCall(&calls, "release-reserve"),
			},
			{
				Name:    "charge",
				Execute: failCall("card declined"),
			},
		},
		CompensateOnFailure: true,
	}); err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	state, err := orchestrator.Create(ctx, "order", nil)
	if err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	state, err = orchestrator.Execute(ctx, state.ID)
	if err == nil {
		t.Fatal("expected Execute to fail")
	}
	if state.Status != StatusCompensated {
		t.Fatalf("expected compensated, got %s", state.Status)
	}
	if !reflect.DeepEqual(calls, []string{"reserve", "release-reserve"}) {
		t.Fatalf("unexpected call order: %+v", calls)
	}
	if len(state.CompensationLog) != 1 || state.CompensationLog[0].StepName != "reserve" {
		t.Fatalf("unexpected compensation log: %+v", state.CompensationLog)
	}
}

func TestRecoveryManagerRetriesFailedSaga(t *testing.T) {
	ctx := context.Background()
	repo := NewMemoryRepository()
	orchestrator := NewOrchestrator(repo)
	attempts := 0

	if err := orchestrator.Register(Definition{
		Type: "sync",
		Steps: []Step{
			{
				Name: "push",
				Execute: func(ctx context.Context, state *State) error {
					attempts++
					if attempts == 1 {
						return errors.New("temporary")
					}
					return nil
				},
			},
		},
	}); err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	state, err := orchestrator.Create(ctx, "sync", nil)
	if err != nil {
		t.Fatalf("Create failed: %v", err)
	}
	if _, err := orchestrator.Execute(ctx, state.ID); err == nil {
		t.Fatal("expected first execution to fail")
	}

	recovery := NewRecoveryManager(repo, orchestrator)
	recovery.RegisterPolicy("sync", RecoveryPolicy{
		Strategy:   RecoveryRetry,
		MaxRetries: 2,
	})

	state, err = recovery.Recover(ctx, state.ID)
	if err != nil {
		t.Fatalf("Recover failed: %v", err)
	}
	if state.Status != StatusCompleted {
		t.Fatalf("expected completed after retry, got %s", state.Status)
	}
	if attempts != 2 {
		t.Fatalf("expected two attempts, got %d", attempts)
	}
	if retryCount(state) != 1 {
		t.Fatalf("expected retry_count=1, got %d", retryCount(state))
	}
}

func recordCall(calls *[]string, name string) func(context.Context, *State) error {
	return func(ctx context.Context, state *State) error {
		*calls = append(*calls, name)
		return nil
	}
}

func failCall(message string) func(context.Context, *State) error {
	return func(ctx context.Context, state *State) error {
		return errors.New(message)
	}
}
