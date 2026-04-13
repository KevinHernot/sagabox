// Package sagabox provides storage-agnostic saga orchestration primitives.
package sagabox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

// Status is the current lifecycle state of a saga.
type Status string

const (
	StatusPending      Status = "pending"
	StatusRunning      Status = "running"
	StatusCompleted    Status = "completed"
	StatusFailed       Status = "failed"
	StatusCompensating Status = "compensating"
	StatusCompensated  Status = "compensated"
	StatusAborted      Status = "aborted"
	StatusRetrying     Status = "retrying"
	StatusManual       Status = "manual_intervention"
)

var (
	// ErrSagaNotFound indicates a repository could not find a saga.
	ErrSagaNotFound = errors.New("saga not found")
	// ErrDefinitionNotFound indicates the orchestrator has no definition for a saga type.
	ErrDefinitionNotFound = errors.New("saga definition not found")
	// ErrInvalidTransition indicates a state transition is not allowed.
	ErrInvalidTransition = errors.New("invalid saga transition")
)

// State is the durable state of a saga.
type State struct {
	ID              string            `json:"id"`
	Type            string            `json:"type"`
	Status          Status            `json:"status"`
	CurrentStep     int               `json:"current_step"`
	CompletedSteps  []int             `json:"completed_steps"`
	FailedSteps     []int             `json:"failed_steps"`
	CompensationLog []CompensationLog `json:"compensation_log"`
	Data            map[string]any    `json:"data,omitempty"`
	Error           string            `json:"error,omitempty"`
	CreatedAt       time.Time         `json:"created_at"`
	UpdatedAt       time.Time         `json:"updated_at"`
	CompletedAt     *time.Time        `json:"completed_at,omitempty"`
}

// CompensationLog records compensation attempts for auditability.
type CompensationLog struct {
	StepName  string        `json:"step_name"`
	Status    string        `json:"status"`
	Error     string        `json:"error,omitempty"`
	Timestamp time.Time     `json:"timestamp"`
	Duration  time.Duration `json:"duration"`
}

// Step is a single forward operation in a saga.
type Step struct {
	Name       string
	Execute    func(ctx context.Context, state *State) error
	Compensate func(ctx context.Context, state *State) error
	Timeout    time.Duration
}

// Definition describes a saga workflow.
type Definition struct {
	Type                string
	Description         string
	Steps               []Step
	CompensateOnFailure bool
}

func newSagaID() (string, error) {
	var bytes [16]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", err
	}
	return "saga_" + hex.EncodeToString(bytes[:]), nil
}

func validateDefinition(definition Definition) error {
	if definition.Type == "" {
		return errors.New("saga definition type is required")
	}
	if len(definition.Steps) == 0 {
		return errors.New("saga definition requires at least one step")
	}
	seen := make(map[string]struct{}, len(definition.Steps))
	for index, step := range definition.Steps {
		if step.Name == "" {
			return fmt.Errorf("step %d name is required", index)
		}
		if _, exists := seen[step.Name]; exists {
			return fmt.Errorf("duplicate step name %q", step.Name)
		}
		seen[step.Name] = struct{}{}
		if step.Execute == nil {
			return fmt.Errorf("step %q execute function is required", step.Name)
		}
	}
	return nil
}

func isTerminal(status Status) bool {
	switch status {
	case StatusCompleted, StatusCompensated, StatusAborted, StatusManual:
		return true
	default:
		return false
	}
}

func cloneState(state *State) *State {
	if state == nil {
		return nil
	}
	clone := *state
	clone.CompletedSteps = append([]int(nil), state.CompletedSteps...)
	clone.FailedSteps = append([]int(nil), state.FailedSteps...)
	clone.CompensationLog = append([]CompensationLog(nil), state.CompensationLog...)
	if state.Data != nil {
		clone.Data = make(map[string]any, len(state.Data))
		for key, value := range state.Data {
			clone.Data[key] = value
		}
	}
	if state.CompletedAt != nil {
		completedAt := *state.CompletedAt
		clone.CompletedAt = &completedAt
	}
	return &clone
}
