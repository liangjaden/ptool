package client

import "context"

// commandContext is rebound for every CLI command, including commands executed
// from an interactive shell. Adapters may opt in without changing Client.
var commandContext = context.Background()

// SetContext propagates command cancellation to cached and future adapters.
func SetContext(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	commandContext = ctx
	for _, instance := range clients {
		bindContext(instance)
	}
}

func bindContext(instance Client) {
	if contextual, ok := instance.(interface{ SetContext(context.Context) }); ok {
		contextual.SetContext(commandContext)
	}
}
