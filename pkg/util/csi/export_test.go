package csi

import "time"

// SetGroupSnapshotDeletionPollInterval overrides the poll interval and returns a restore func.
func SetGroupSnapshotDeletionPollInterval(d time.Duration) func() {
	old := groupSnapshotDeletionPollInterval
	groupSnapshotDeletionPollInterval = d
	return func() { groupSnapshotDeletionPollInterval = old }
}
