# VolumeGroupSnapshot cleanup for CSI snapshot backups

_Note_: The preferred style for design documents is one sentence per line.

## Abstract
CSI snapshot backups (without the data mover) of VolumeGroupSnapshot (VGS) members leak their snapshots, both as Kubernetes objects and as snapshots on the storage backend.
This proposal removes the group snapshot API objects when the backup finishes, and deletes the group snapshot from the storage when the backup is deleted, following the CSI spec and KEP-3476.
Data mover backups are covered by a separate proposal.
Tracked in velero-io/velero#10688.

## Background
The CSI spec forbids calling `DeleteSnapshot` for a snapshot that the driver reported with a `group_snapshot_id`.
Members are deleted with `DeleteVolumeGroupSnapshot`, which takes the group handle and the complete list of member snapshot IDs.
external-snapshotter follows this:
- the CSI sidecar calls `DeleteSnapshot` for a VolumeSnapshotContent (VSC) only if its `deletionPolicy` is `Delete` and `status.volumeGroupSnapshotHandle` is not set;
- it calls `DeleteVolumeGroupSnapshot` only for a VolumeGroupSnapshotContent (VGSC) with `deletionPolicy: Delete`, with the member list from the VGSC.

The policy of a member VSC therefore never deletes a member from the storage.
Only the group decides.
`Retain` on a member VSC only makes sure that the sidecar never calls `DeleteSnapshot` for it, also for drivers that do not report the group ID.

For a regular CSI snapshot, Velero keeps the snapshot on the storage and only the handle in the backup.
When the backup finishes, the VSC is set to `Retain` and the VolumeSnapshot and the VSC are deleted.
When the backup is deleted, the VSC delete action creates a temporary static VSC with `Delete` from the stored VSC, which makes the sidecar call `DeleteSnapshot`.

Velero currently leaks for groups:
- the member VSCs, because they are set to `Retain` when the backup finishes, but never deleted;
- the group snapshot on the storage, because the VGSC is not stored in the backup, and the temporary VSC of a member never deletes anything: the sidecar does not call `DeleteSnapshot` for a member.

## Goals
- No snapshot API objects of a group remain in the cluster after a CSI snapshot backup finishes.
- Deleting a CSI snapshot backup deletes its group snapshots from the storage through `DeleteVolumeGroupSnapshot`.

## Non Goals
- Data mover backups.
- Changing how members are restored, they are still restored as independent snapshots.
  Restoring groups with more than one member depends on velero-io/velero#10863.
- Storing the VolumeGroupSnapshot object itself in the backup.
- Deleting the group snapshots of backups created before this change.
- Support for CSI drivers that violate the spec.

## High-Level Design
1. When the backup finishes, the VGSC is set to `Retain` and deleted together with the VGS, as before.
   The member VSCs, already set to `Retain`, are deleted after the group.
   Only the API objects are removed, the group snapshot stays on the storage.
2. The VGSC is stored in the backup as an additional item of the member VolumeSnapshot, like the VSC.
   Restore skips it.
3. When the backup is deleted, a new delete item action creates a temporary static VGSC with `Delete` from the stored VGSC, which makes the sidecar call `DeleteVolumeGroupSnapshot`.
   The VSC delete action skips group members.

## Detailed Design

### Cleanup at backup end
`CleanupBackupVolumeGroupSnapshots` sets the VGSC to `Retain` before it deletes the VGSC and the VGS.
If the backup is being deleted (phase `Deleting`), it uses `Delete` instead, because the backup no longer owns the group snapshot.
Member VSCs are found by backup UID label and `status.volumeGroupSnapshotHandle`.
They are set to `Retain` before the VGS is deleted and deleted after it, if the group was cleaned up without errors.
All steps stay idempotent, because the cleanup is retried through `VolumeGroupSnapshotCleanupCompletedAnnotation`.

### Storing the VGSC
The VolumeSnapshot backup action reads `status.volumeGroupSnapshotName`, finds the bound VGSC through the VGS, and returns it as an additional item and an item to update.
The VGSC therefore is stored again when the backup is finalized, before the cleanup at backup end deletes it, so its `status` is complete.
The secret referenced by the deletion-secret annotations of the VGSC is stored too, like for the VSC.
The stored VGSC contains:
- the driver and the group handle;
- `status.volumeSnapshotInfoList` with all member handles;
- the deletion-secret annotations;
- `spec.volumeGroupSnapshotClassName`.

Storing it is preferred over rebuilding it from the stored members, because members excluded by a volume policy are missing from the backup, and the driver rejects a partial member list.
`kuberesource.VolumeGroupSnapshots` uses the wrong API group (`snapshot.storage.k8s.io`) and is fixed, and `kuberesource.VolumeGroupSnapshotContents` is added.

### Deleting a group
The temporary VGSC:
- has a name derived from the group handle, so retries reuse it;
- uses `spec.source.groupSnapshotHandles` with the group handle and all member snapshot handles;
- has `deletionPolicy: Delete`, the driver and the deletion-secret annotations of the stored VGSC, and a placeholder `volumeGroupSnapshotRef`;
- has the `volumeGroupSnapshotClassName` of the stored VGSC, if that class still exists for the same driver.
  The sidecar reads the credentials for `GetVolumeGroupSnapshot` from the class parameters, and never syncs the content if the class is missing;
- carries the finalizer `groupsnapshot.storage.kubernetes.io/volumegroupsnapshotcontent-bound-protection`.
  The common controller never adds it to unbound contents, and without it the object would be removed before the sidecar calls the driver.

The action waits until `status.volumeGroupSnapshotHandle` is set, because the sidecar only calls `DeleteVolumeGroupSnapshot` then.
It then deletes the VGSC and waits until it is gone.
On timeout it sets the VGSC to `Retain`, removes the finalizer, deletes it, and returns an error, so the backup deletion fails visibly.
Only VGSCs with the label of the backup are deleted.
The VGSC API version (v1beta1, v1beta2, v1) is resolved at runtime.

The cleanup at backup end runs again after the delete item actions, for group snapshots still left in the cluster.
`DeleteVolumeGroupSnapshot` is idempotent, so deleting a group twice is harmless.

### Restore
A restore item action skips `VolumeGroupSnapshotContent`.
Restoring it adds nothing, because PVCs are restored from single VolumeSnapshots, and a restored content could delete or recreate snapshots.

## Alternatives Considered
- **Recreate plain VSCs without group information.** Not possible: the sidecar fills `status.volumeGroupSnapshotHandle` for drivers that report a group ID, and the spec forbids `DeleteSnapshot` for members.
- **Static VGS bound to the stored VGSC, then delete the VGS.** Spec-compliant, but creates member VolumeSnapshots and VSCs just to delete them.
- **Rebuild the group from the stored members.** Not done, not even as a fallback for older backups, because the member list can be incomplete.
- **Store the VolumeGroupSnapshot too.** Not needed for deletion, and risky at restore: it holds the original selector and would create a new group snapshot.

## Security Considerations
The temporary VGSC reuses the deletion-secret annotations of the stored VGSC and the credentials of its class, the same way the VSC delete action reuses the stored VSC.

## Compatibility
Backups created before this change have no stored VGSC.
They can still be deleted and restored, but their group snapshots stay on the storage and must be cleaned up manually.
The VSC delete action now skips their member VSCs.
Before, it did not delete them on the storage either if the driver reports the group ID, and otherwise made the sidecar call the forbidden `DeleteSnapshot`.

Velero versions without this change restore the stored VGSC, because they lack the restore item action that skips it.
Restore removes its `status`, so for a dynamically created VGSC the sidecar would create a new group snapshot of the original volumes.
Restoring backups created with this change with an older Velero should therefore exclude `volumegroupsnapshotcontents.groupsnapshot.storage.k8s.io`.

## Implementation
1. Delete member VSCs at backup end.
2. Store the VGSC in the backup and skip it on restore.
3. Delete group snapshots on backup deletion.
4. E2E test that deletes a CSI snapshot backup and checks that no snapshot is left on the storage.
