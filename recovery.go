package sagabox

import (
	"context"
	"fmt"
	"math"
	"time"
)

// RecoveryStrategy describes how failed sagas are recovered.
type RecoveryStrategy string

const (
	RecoveryRetry      RecoveryStrategy = "retry"
	RecoveryCompensate RecoveryStrategy = "compensate"
	RecoveryManual     RecoveryStrategy = "manual"
	RecoveryIgnore     RecoveryStrategy = "ignore"
)

// RecoveryPolicy controls recovery behavior for a saga type.
type RecoveryPolicy struct {
	Strategy               RecoveryStrategy
	MaxRetries             int
	InitialDelay           time.Duration
	MaxDelay               time.Duration
	BackoffMultiplier      float64
	CompensateOnMaxRetries bool
}

// RecoveryManager applies recovery policies to failed sagas.
type RecoveryManager struct {
	repository   Repository
	orchestrator *Orchestrator
	policies     map[string]RecoveryPolicy
}

// NewRecoveryManager creates a recovery manager.
func NewRecoveryManager(repository Repository, orchestrator *Orchestrator) *RecoveryManager {
	return &RecoveryManager{
		repository:   repository,
		orchestrator: orchestrator,
		policies:     make(map[string]RecoveryPolicy),
	}
}

// RegisterPolicy registers a recovery policy for a saga type.
func (m *RecoveryManager) RegisterPolicy(sagaType string, policy RecoveryPolicy) {
	if policy.Strategy == "" {
		policy.Strategy = RecoveryRetry
	}
	if policy.BackoffMultiplier <= 0 {
		policy.BackoffMultiplier = 2
	}
	m.policies[sagaType] = policy
}

// Recover applies the registered recovery policy for a saga.
func (m *RecoveryManager) Recover(ctx context.Context, sagaID string) (*State, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	state, err := m.repository.Get(ctx, sagaID)
	if err != nil {
		return nil, err
	}

	policy, exists := m.policies[state.Type]
	if !exists {
		return state, fmt.Errorf("no recovery policy for saga type %s", state.Type)
	}

	switch policy.Strategy {
	case RecoveryRetry:
		return m.retry(ctx, state, policy)
	case RecoveryCompensate:
		return m.orchestrator.Compensate(ctx, state.ID)
	case RecoveryManual:
		state.Status = StatusManual
		state.UpdatedAt = time.Now().UTC()
		if err := m.repository.Save(ctx, state); err != nil {
			return state, err
		}
		return state, nil
	case RecoveryIgnore:
		return state, nil
	default:
		return state, fmt.Errorf("unknown recovery strategy %s", policy.Strategy)
	}
}

func (m *RecoveryManager) retry(ctx context.Context, state *State, policy RecoveryPolicy) (*State, error) {
	retries := retryCount(state)
	if retries >= policy.MaxRetries {
		if policy.CompensateOnMaxRetries {
			return m.orchestrator.Compensate(ctx, state.ID)
		}
		state.Status = StatusManual
		state.UpdatedAt = time.Now().UTC()
		if err := m.repository.Save(ctx, state); err != nil {
			return state, err
		}
		return state, fmt.Errorf("max retries exceeded for saga %s", state.ID)
	}

	delay := retryDelay(policy, retries)
	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return state, ctx.Err()
		case <-timer.C:
		}
	}

	if state.Data == nil {
		state.Data = make(map[string]any)
	}
	state.Data["retry_count"] = retries + 1
	state.Error = ""
	state.Status = StatusRetrying
	state.UpdatedAt = time.Now().UTC()
	if err := m.repository.Save(ctx, state); err != nil {
		return state, err
	}

	return m.orchestrator.Execute(ctx, state.ID)
}

func retryDelay(policy RecoveryPolicy, retries int) time.Duration {
	if policy.InitialDelay <= 0 {
		return 0
	}
	multiplier := policy.BackoffMultiplier
	if multiplier <= 0 {
		multiplier = 2
	}

	delay := float64(policy.InitialDelay) * math.Pow(multiplier, float64(retries))
	if policy.MaxDelay > 0 && time.Duration(delay) > policy.MaxDelay {
		return policy.MaxDelay
	}
	return time.Duration(delay)
}

func retryCount(state *State) int {
	if state == nil || state.Data == nil {
		return 0
	}
	switch value := state.Data["retry_count"].(type) {
	case int:
		return value
	case int64:
		return int(value)
	case float64:
		return int(value)
	default:
		return 0
	}
}
