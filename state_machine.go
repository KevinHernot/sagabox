package sagabox

import (
	"fmt"
	"time"
)

// StateMachine validates lifecycle transitions.
type StateMachine struct {
	transitions map[Status]map[Status]struct{}
	now         func() time.Time
}

// NewStateMachine creates a state machine with default saga transitions.
func NewStateMachine() *StateMachine {
	machine := &StateMachine{
		transitions: make(map[Status]map[Status]struct{}),
		now:         time.Now,
	}
	machine.allow(StatusPending, StatusRunning, StatusAborted)
	machine.allow(StatusRunning, StatusCompleted, StatusFailed)
	machine.allow(StatusFailed, StatusCompensating, StatusRetrying, StatusManual)
	machine.allow(StatusRetrying, StatusRunning, StatusFailed, StatusCompensating)
	machine.allow(StatusCompensating, StatusCompensated, StatusFailed, StatusManual)
	return machine
}

// CanTransition reports whether from can transition to to.
func (m *StateMachine) CanTransition(from Status, to Status) bool {
	if from == to {
		return true
	}
	allowed, exists := m.transitions[from]
	if !exists {
		return false
	}
	_, ok := allowed[to]
	return ok
}

// Transition applies a valid state transition.
func (m *StateMachine) Transition(state *State, to Status) error {
	if state == nil {
		return fmt.Errorf("%w: nil state", ErrInvalidTransition)
	}
	from := state.Status
	if !m.CanTransition(from, to) {
		return fmt.Errorf("%w: %s to %s", ErrInvalidTransition, from, to)
	}

	now := m.now().UTC()
	state.Status = to
	state.UpdatedAt = now
	if isTerminal(to) {
		state.CompletedAt = &now
	}
	return nil
}

func (m *StateMachine) allow(from Status, targets ...Status) {
	if m.transitions[from] == nil {
		m.transitions[from] = make(map[Status]struct{}, len(targets))
	}
	for _, target := range targets {
		m.transitions[from][target] = struct{}{}
	}
}
