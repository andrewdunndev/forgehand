package fleet

import (
	"context"

	"gitlab.com/gitlab-org/fleeting/fleeting/provider"
)

// heartbeat makes taskscaler call the plugin's Heartbeat before each Acquire
// hands an instance out. The plugin check is the whole probe, so nothing more
// is done over the connection.
func heartbeat(context.Context, provider.ConnectInfo) error { return nil }
