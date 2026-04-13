package sagabox

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Orchestrator runs registered saga definitions.
type Orchestrator struct {
	repository   Repository
	stateMachine *StateMachine
	definitions  map[string]Definition
	mu           sync.RWMutex
	now          func() time.Time
}

// NewOrchestrator creates an orchestrator.
func NewOrchestrator(repository Repository) *Orchestrator {
	return &Orchestrator{
		repository:   repository,
		stateMachine: NewStateMachine(),
		definitions:  make(map[string]Definition),
		now:          time.Now,
	}
}

// Register registers a saga definition.
func (o *Orchestrator) Register(definition Definition) error {
	if err := validateDefinition(definition); err != nil {
		return err
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	o.definitions[definition.Type] = definition
	return nil
}

// Create creates a pending saga instance.
func (o *Orchestrator) Create(ctx context.Context, sagaType string, data map[string]any) (*State, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if o == nil || o.repository == nil {
		return nil, errors.New("nil saga repository")
	}
	if _, err := o.definition(sagaType); err != nil {
		return nil, err
	}

	id, err := newSagaID()
	if err != nil {
		return nil, err
	}

	now := o.now().UTC()
	state := &State{
		ID:             id,
		Type:           sagaType,
		Status:         StatusPending,
		Data:           cloneData(data),
		CreatedAt:      now,
		UpdatedAt:      now,
		CompletedSteps: []int{},
		FailedSteps:    []int{},
	}

	if err := o.repository.Create(ctx, state); err != nil {
		return nil, err
	}
	return cloneState(state), nil
}

// Execute runs a saga from its current step.
func (o *Orchestrator) Execute(ctx context.Context, sagaID string) (*State, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	state, err := o.repository.Get(ctx, sagaID)
	if err != nil {
		return nil, err
	}
	definition, err := o.definition(state.Type)
	if err != nil {
		return nil, err
	}

	if state.Status == StatusPending || state.Status == StatusRetrying {
		if err := o.stateMachine.Transition(state, StatusRunning); err != nil {
			return state, err
		}
		if err := o.repository.Save(ctx, state); err != nil {
			return state, err
		}
	}
	if state.Status != StatusRunning {
		return state, fmt.Errorf("%w: cannot execute saga in status %s", ErrInvalidTransition, state.Status)
	}

	for index := state.CurrentStep; index < len(definition.Steps); index++ {
		if stepCompleted(state, index) {
			continue
		}

		step := definition.Steps[index]
		if err := executeStep(ctx, step, state); err != nil {
			state.FailedSteps = appendIfMissing(state.FailedSteps, index)
			state.Error = fmt.Sprintf("%s: %v", step.Name, err)
			_ = o.stateMachine.Transition(state, StatusFailed)
			_ = o.repository.Save(ctx, state)

			if definition.CompensateOnFailure {
				compensated, compErr := o.Compensate(ctx, state.ID)
				if compErr != nil {
					return compensated, fmt.Errorf("step %s failed and compensation failed: %w", step.Name, compErr)
				}
				return compensated, fmt.Errorf("step %s failed: %w", step.Name, err)
			}
			return state, fmt.Errorf("step %s failed: %w", step.Name, err)
		}

		state.CompletedSteps = appendIfMissing(state.CompletedSteps, index)
		state.CurrentStep = index + 1
		state.UpdatedAt = o.now().UTC()
		if err := o.repository.Save(ctx, state); err != nil {
			return state, err
		}
	}

	if err := o.stateMachine.Transition(state, StatusCompleted); err != nil {
		return state, err
	}
	if err := o.repository.Save(ctx, state); err != nil {
		return state, err
	}
	return cloneState(state), nil
}

// Compensate compensates completed steps in reverse order.
func (o *Orchestrator) Compensate(ctx context.Context, sagaID string) (*State, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	state, err := o.repository.Get(ctx, sagaID)
	if err != nil {
		return nil, err
	}
	definition, err := o.definition(state.Type)
	if err != nil {
		return state, err
	}

	if state.Status != StatusCompensating {
		if err := o.stateMachine.Transition(state, StatusCompensating); err != nil {
			return state, err
		}
	}

	for i := len(state.CompletedSteps) - 1; i >= 0; i-- {
		stepIndex := state.CompletedSteps[i]
		if stepIndex < 0 || stepIndex >= len(definition.Steps) {
			continue
		}
		step := definition.Steps[stepIndex]
		if step.Compensate == nil {
			state.CompensationLog = append(state.CompensationLog, CompensationLog{
				StepName:  step.Name,
				Status:    "skipped",
				Timestamp: o.now().UTC(),
			})
			continue
		}

		start := o.now()
		err := executeCompensationStep(ctx, step, state)
		entry := CompensationLog{
			StepName:  step.Name,
			Status:    "completed",
			Timestamp: o.now().UTC(),
			Duration:  time.Since(start),
		}
		if err != nil {
			entry.Status = "failed"
			entry.Error = err.Error()
			state.CompensationLog = append(state.CompensationLog, entry)
			state.Error = fmt.Sprintf("compensation %s: %v", step.Name, err)
			_ = o.stateMachine.Transition(state, StatusFailed)
			_ = o.repository.Save(ctx, state)
			return state, err
		}
		state.CompensationLog = append(state.CompensationLog, entry)
	}

	if err := o.stateMachine.Transition(state, StatusCompensated); err != nil {
		return state, err
	}
	if err := o.repository.Save(ctx, state); err != nil {
		return state, err
	}
	return cloneState(state), nil
}

func (o *Orchestrator) definition(sagaType string) (Definition, error) {
	o.mu.RLock()
	defer o.mu.RUnlock()

	definition, exists := o.definitions[sagaType]
	if !exists {
		return Definition{}, fmt.Errorf("%w: %s", ErrDefinitionNotFound, sagaType)
	}
	return definition, nil
}

func executeStep(ctx context.Context, step Step, state *State) error {
	if step.Timeout <= 0 {
		return step.Execute(ctx, state)
	}

	stepCtx, cancel := context.WithTimeout(ctx, step.Timeout)
	defer cancel()
	return step.Execute(stepCtx, state)
}

func executeCompensationStep(ctx context.Context, step Step, state *State) error {
	if step.Timeout <= 0 {
		return step.Compensate(ctx, state)
	}

	stepCtx, cancel := context.WithTimeout(ctx, step.Timeout)
	defer cancel()
	return step.Compensate(stepCtx, state)
}

func stepCompleted(state *State, step int) bool {
	for _, completed := range state.CompletedSteps {
		if completed == step {
			return true
		}
	}
	return false
}

func appendIfMissing(values []int, value int) []int {
	for _, existing := range values {
		if existing == value {
			return values
		}
	}
	return append(values, value)
}

func cloneData(data map[string]any) map[string]any {
	if len(data) == 0 {
		return nil
	}
	cloned := make(map[string]any, len(data))
	for key, value := range data {
		cloned[key] = value
	}
	return cloned
}
