package orchestration

import "github.com/tetsup/flexraid/pkg/metrics"

// runtimeMetricsBootstrap contains identity snapshots used only to seed a
// newly attached or reattached Metrics publisher. Live events and their FIFO
// remain in runtimeMetricsSources; these retained facts are read only when a
// publisher bootstrap snapshot is assembled, never by the live event path.
type runtimeMetricsBootstrap struct {
	initialSnapshotComplete bool
	sourceIDs               map[string]struct{}
	cleanupCandidateFiles   []metrics.CleanupCandidateFileIdentity
}
