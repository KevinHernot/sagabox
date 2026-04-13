# Sagabox

Small saga orchestration primitives for Go services.

`sagabox` is a neutral extraction of long-running workflow patterns: explicit state transitions, resumable steps, compensation, recovery policies, and repository-backed state. It is intentionally storage-agnostic so applications can bring PostgreSQL, SQLite, Valkey, files, or any other persistence layer.

## What Is Included

- `StateMachine` with guarded saga status transitions
- `Orchestrator` for step execution and reverse-order compensation
- `Repository` interface for durable state
- `MemoryRepository` for tests and examples
- `RecoveryManager` with retry, compensate, ignore, and manual strategies
- Step-level timeouts and retry metadata

## Quick Start

```go
repo := sagabox.NewMemoryRepository()
orchestrator := sagabox.NewOrchestrator(repo)

_ = orchestrator.Register(sagabox.Definition{
	Type: "account_setup",
	Steps: []sagabox.Step{
		{
			Name: "create-profile",
			Execute: func(ctx context.Context, state *sagabox.State) error {
				return nil
			},
			Compensate: func(ctx context.Context, state *sagabox.State) error {
				return nil
			},
		},
	},
	CompensateOnFailure: true,
})

state, _ := orchestrator.Create(context.Background(), "account_setup", nil)
state, err := orchestrator.Execute(context.Background(), state.ID)
```

## Recovery

```go
recovery := sagabox.NewRecoveryManager(repo, orchestrator)
recovery.RegisterPolicy("account_setup", sagabox.RecoveryPolicy{
	Strategy:               sagabox.RecoveryRetry,
	MaxRetries:             3,
	InitialDelay:           time.Second,
	BackoffMultiplier:      2,
	CompensateOnMaxRetries: true,
})
```

## Development

```bash
go test ./...
```

## License

[MIT](LICENSE)
