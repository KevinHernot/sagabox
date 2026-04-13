package sagabox

import (
	"context"
	"sync"
)

// Repository persists saga state.
type Repository interface {
	Create(ctx context.Context, state *State) error
	Save(ctx context.Context, state *State) error
	Get(ctx context.Context, id string) (*State, error)
	List(ctx context.Context, statuses ...Status) ([]*State, error)
	Delete(ctx context.Context, id string) error
}

// MemoryRepository stores saga state in process memory.
type MemoryRepository struct {
	mu     sync.RWMutex
	states map[string]*State
}

// NewMemoryRepository creates an in-memory repository.
func NewMemoryRepository() *MemoryRepository {
	return &MemoryRepository{states: make(map[string]*State)}
}

// Create stores a new saga.
func (r *MemoryRepository) Create(ctx context.Context, state *State) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.states[state.ID] = cloneState(state)
	return nil
}

// Save updates an existing saga.
func (r *MemoryRepository) Save(ctx context.Context, state *State) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.states[state.ID]; !exists {
		return ErrSagaNotFound
	}
	r.states[state.ID] = cloneState(state)
	return nil
}

// Get returns a copy of a saga.
func (r *MemoryRepository) Get(ctx context.Context, id string) (*State, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	state, exists := r.states[id]
	if !exists {
		return nil, ErrSagaNotFound
	}
	return cloneState(state), nil
}

// List returns sagas matching the requested statuses.
func (r *MemoryRepository) List(ctx context.Context, statuses ...Status) ([]*State, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	statusSet := make(map[Status]struct{}, len(statuses))
	for _, status := range statuses {
		statusSet[status] = struct{}{}
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	states := make([]*State, 0, len(r.states))
	for _, state := range r.states {
		if len(statusSet) > 0 {
			if _, ok := statusSet[state.Status]; !ok {
				continue
			}
		}
		states = append(states, cloneState(state))
	}
	return states, nil
}

// Delete removes a saga.
func (r *MemoryRepository) Delete(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.states, id)
	return nil
}

var _ Repository = (*MemoryRepository)(nil)
