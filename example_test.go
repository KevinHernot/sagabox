package sagabox_test

import (
	"context"
	"fmt"

	"github.com/kevinhernot/sagabox"
)

func ExampleOrchestrator() {
	ctx := context.Background()
	repo := sagabox.NewMemoryRepository()
	orchestrator := sagabox.NewOrchestrator(repo)

	_ = orchestrator.Register(sagabox.Definition{
		Type: "demo",
		Steps: []sagabox.Step{
			{
				Name: "step-one",
				Execute: func(ctx context.Context, state *sagabox.State) error {
					fmt.Println("step one")
					return nil
				},
			},
		},
	})

	state, _ := orchestrator.Create(ctx, "demo", nil)
	state, _ = orchestrator.Execute(ctx, state.ID)

	fmt.Println(state.Status)
	// Output:
	// step one
	// completed
}
