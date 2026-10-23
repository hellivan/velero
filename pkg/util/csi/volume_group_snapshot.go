/*
Copyright the Velero contributors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package csi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/cockroachdb/errors"
	volumegroupsnapshotv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumegroupsnapshot/v1"
	snapshotv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	"github.com/sirupsen/logrus"
	corev1api "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubeerrs "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"

	velerov1 "github.com/velero-io/velero/pkg/apis/velero/v1"
	"github.com/velero-io/velero/pkg/label"
	kubeutil "github.com/velero-io/velero/pkg/util/kube"
)

// CleanupBackupVolumeGroupSnapshots removes group snapshot API objects associated
// with a Backup. Cleanup is idempotent and errors are returned to the caller so
// normal Backup reconciliation or offline deletion cleanup can report them.
//
// The VolumeGroupSnapshotContent is retained, because the backup owns the group
// snapshot on the storage, unless the backup is being deleted. Then it is set to
// Delete, which makes the CSI sidecar call DeleteVolumeGroupSnapshot with the
// complete member list once the VolumeGroupSnapshot is deleted. The member
// VolumeSnapshotContent objects are deleted after the group.
func CleanupBackupVolumeGroupSnapshots(ctx context.Context, backup *velerov1.Backup, client crclient.Client, log logrus.FieldLogger) error {
	if backup.UID == "" {
		return nil
	}

	contentPolicy := snapshotv1.VolumeSnapshotContentRetain
	if backup.Status.Phase == velerov1.BackupPhaseDeleting {
		contentPolicy = snapshotv1.VolumeSnapshotContentDelete
	}

	var cleanupErrs []error
	groups, err := ListVGS(ctx, client, "", map[string]string{velerov1.BackupUIDLabel: string(backup.UID)})
	if err != nil {
		if errors.Is(err, ErrVGSAPINotAvailable) {
			return nil
		}
		cleanupErrs = append(cleanupErrs, errors.Wrap(err, "listing backup VolumeGroupSnapshots"))
	}
	contents, err := ListVGSC(ctx, client, map[string]string{velerov1.BackupUIDLabel: string(backup.UID)})
	if err != nil && !errors.Is(err, ErrVGSAPINotAvailable) {
		cleanupErrs = append(cleanupErrs, errors.Wrap(err, "listing backup VolumeGroupSnapshotContents"))
	}
	processedContents := map[string]struct{}{}
	if err == nil {
		for i := range contents.Items {
			content := &contents.Items[i]
			if err := setPolicyAndDeleteVGSC(ctx, client, content.Name, contentPolicy, nil, false); err != nil {
				cleanupErrs = append(cleanupErrs, err)
			} else {
				processedContents[content.Name] = struct{}{}
			}
		}
	}

	memberContentNames := map[string]struct{}{}
	if groups != nil && len(groups.Items) > 0 {
		memberVS := &snapshotv1.VolumeSnapshotList{}
		if err := client.List(ctx, memberVS, crclient.MatchingLabels(map[string]string{velerov1.BackupUIDLabel: string(backup.UID)})); err != nil {
			cleanupErrs = append(cleanupErrs, errors.Wrap(err, "listing backup VolumeSnapshots"))
		}
		for i := range memberVS.Items {
			vs := &memberVS.Items[i]
			if vs.Status == nil || vs.Status.VolumeGroupSnapshotName == nil || vs.Status.BoundVolumeSnapshotContentName == nil {
				continue
			}
			memberContentNames[*vs.Status.BoundVolumeSnapshotContentName] = struct{}{}
		}
	}
	memberContents := &snapshotv1.VolumeSnapshotContentList{}
	if err := client.List(ctx, memberContents, crclient.MatchingLabels(map[string]string{velerov1.BackupUIDLabel: string(backup.UID)})); err != nil {
		cleanupErrs = append(cleanupErrs, errors.Wrap(err, "listing backup VolumeSnapshotContents"))
	}
	// VGS members skip individual finalization while the parent exists. Set
	// their contents to Retain before VGS deletion, so the CSI sidecar never
	// calls DeleteSnapshot for a member, even if a driver omitted the member
	// VolumeGroupSnapshotHandle status field. Members are only deleted from the
	// storage through their group.
	memberRetentionFailed := false
	var memberContentsToDelete []string
	for i := range memberContents.Items {
		content := &memberContents.Items[i]
		if !isVGSMemberContent(content, memberContentNames) {
			continue
		}
		memberContentsToDelete = append(memberContentsToDelete, content.Name)
		if content.Spec.DeletionPolicy == snapshotv1.VolumeSnapshotContentRetain {
			continue
		}
		if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			current := &snapshotv1.VolumeSnapshotContent{}
			if err := client.Get(ctx, crclient.ObjectKeyFromObject(content), current); err != nil {
				return err
			}
			current.Spec.DeletionPolicy = snapshotv1.VolumeSnapshotContentRetain
			return client.Update(ctx, current)
		}); err != nil {
			cleanupErrs = append(cleanupErrs, errors.Wrapf(err, "retaining VolumeSnapshotContent %s", content.Name))
			memberRetentionFailed = true
		}
	}

	if groups != nil {
		for i := range groups.Items {
			group := &groups.Items[i]
			if group.Status != nil && group.Status.BoundVolumeGroupSnapshotContentName != nil {
				contentName := *group.Status.BoundVolumeGroupSnapshotContentName
				_, processed := processedContents[contentName]
				// The label pass handles the normal path. This status-based fallback
				// recovers content when backup processing failed before labels were set.
				if !processed {
					content, err := GetVGSC(ctx, client, contentName)
					if err != nil && !apierrors.IsNotFound(err) {
						cleanupErrs = append(cleanupErrs, errors.Wrapf(err, "getting content of VolumeGroupSnapshot %s/%s", group.Namespace, group.Name))
						continue
					}
					if err == nil {
						ref := content.Spec.VolumeGroupSnapshotRef
						if ref.UID != group.UID || ref.Name != group.Name || ref.Namespace != group.Namespace {
							cleanupErrs = append(cleanupErrs, errors.Errorf("VolumeGroupSnapshotContent %s is not bound to %s/%s", content.Name, group.Namespace, group.Name))
						} else if err := setPolicyAndDeleteVGSC(ctx, client, contentName, contentPolicy, backup, true); err != nil {
							cleanupErrs = append(cleanupErrs, err)
							continue
						}
					}
				}
			}

			if memberRetentionFailed {
				continue
			}
			log.Infof("Cleaning up VolumeGroupSnapshot %s/%s after backup finalization", group.Namespace, group.Name)
			if err := DeleteVGS(ctx, client, group.Namespace, group.Name); err != nil && !apierrors.IsNotFound(err) {
				cleanupErrs = append(cleanupErrs, errors.Wrapf(err, "deleting VolumeGroupSnapshot %s/%s", group.Namespace, group.Name))
			}
		}
	}

	// The CSI sidecar does not remove Retain member contents, so delete the API
	// objects once the group is gone. This only drops the objects; the storage
	// snapshots belong to the group. The status handle keeps them discoverable
	// on retries, once the member VolumeSnapshots are gone.
	if len(cleanupErrs) == 0 {
		for _, name := range memberContentsToDelete {
			content := &snapshotv1.VolumeSnapshotContent{ObjectMeta: metav1.ObjectMeta{Name: name}}
			if err := client.Delete(ctx, content); err != nil && !apierrors.IsNotFound(err) {
				cleanupErrs = append(cleanupErrs, errors.Wrapf(err, "deleting VolumeSnapshotContent %s", name))
			}
		}
	}
	return kubeerrs.NewAggregate(cleanupErrs)
}

// isVGSMemberContent reports whether a content belongs to a group snapshot,
// either because its VolumeSnapshot is a group member or because the CSI
// sidecar recorded the group handle in its status.
func isVGSMemberContent(content *snapshotv1.VolumeSnapshotContent, memberContentNames map[string]struct{}) bool {
	if _, ok := memberContentNames[content.Name]; ok {
		return true
	}
	return content.Status != nil && content.Status.VolumeGroupSnapshotHandle != nil
}

func setPolicyAndDeleteVGSC(ctx context.Context, client crclient.Client, contentName string,
	policy snapshotv1.DeletionPolicy, backup *velerov1.Backup, labelContent bool) error {
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		content, err := GetVGSC(ctx, client, contentName)
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return err
		}
		if labelContent {
			kubeutil.AddLabels(&content.ObjectMeta, map[string]string{
				velerov1.BackupNameLabel: label.GetValidName(backup.Name),
				velerov1.BackupUIDLabel:  string(backup.UID),
			})
		}
		content.Spec.DeletionPolicy = policy
		if _, err := UpdateVGSC(ctx, client, content); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return errors.Wrapf(err, "setting deletion policy of VolumeGroupSnapshotContent %s", contentName)
	}
	if err := DeleteVGSC(ctx, client, contentName); err != nil && !apierrors.IsNotFound(err) {
		return errors.Wrapf(err, "deleting VolumeGroupSnapshotContent %s", contentName)
	}
	return nil
}

// VGSCBoundProtectionFinalizer is added by the snapshot controller to bound
// VolumeGroupSnapshotContents. It is never added to unbound contents, but the
// CSI sidecar only calls DeleteVolumeGroupSnapshot for contents being deleted
// that still carry it.
const VGSCBoundProtectionFinalizer = "groupsnapshot.storage.kubernetes.io/volumegroupsnapshotcontent-bound-protection"

const defaultGroupSnapshotDeletionTimeout = 10 * time.Minute

var groupSnapshotDeletionPollInterval = time.Second

// GroupSnapshotDeletion describes a group snapshot on the storage backend that
// has to be deleted.
type GroupSnapshotDeletion struct {
	Driver string
	// GroupHandle is the CSI group_snapshot_id.
	GroupHandle string
	// SnapshotHandles must contain the CSI snapshot_id of every member of the group.
	SnapshotHandles []string
	// Annotations are copied to the temporary content, they hold the deletion secret.
	Annotations map[string]string
	// ClassName is the VolumeGroupSnapshotClass of the original content. The CSI
	// sidecar reads the credentials for importing the group from its parameters.
	ClassName string
}

// DeleteBackendGroupSnapshot deletes a group snapshot, including all its members, from
// the storage backend. Members of a group must not be deleted individually, the
// group is deleted by deleting a pre-provisioned VolumeGroupSnapshotContent with
// DeletionPolicy Delete, which makes the CSI sidecar call DeleteVolumeGroupSnapshot.
// The call is idempotent. A zero timeout selects a default.
func DeleteBackendGroupSnapshot(
	ctx context.Context,
	client crclient.Client,
	group GroupSnapshotDeletion,
	timeout time.Duration,
	log logrus.FieldLogger,
) error {
	if group.Driver == "" || group.GroupHandle == "" || len(group.SnapshotHandles) == 0 {
		return errors.Errorf("incomplete group snapshot, driver %q, group handle %q, %d snapshot handles",
			group.Driver, group.GroupHandle, len(group.SnapshotHandles))
	}
	if timeout <= 0 {
		timeout = defaultGroupSnapshotDeletionTimeout
	}

	// The name only depends on the group, so a retry finds the content left by a previous attempt.
	hash := sha256.Sum256([]byte(group.GroupHandle))
	name := "velero-vgsc-delete-" + hex.EncodeToString(hash[:])[:24]
	log = log.WithField("volumeGroupSnapshotContent", name)

	className, err := groupSnapshotClassForDeletion(ctx, client, group, log)
	if err != nil {
		return err
	}

	content := &volumegroupsnapshotv1.VolumeGroupSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Annotations: group.Annotations,
			Finalizers:  []string{VGSCBoundProtectionFinalizer},
		},
		Spec: volumegroupsnapshotv1.VolumeGroupSnapshotContentSpec{
			DeletionPolicy: snapshotv1.VolumeSnapshotContentDelete,
			Driver:         group.Driver,
			// Required by the CRD. The content is not bound to any VolumeGroupSnapshot.
			VolumeGroupSnapshotRef: corev1api.ObjectReference{
				Kind:      "VolumeGroupSnapshot",
				Namespace: "ns-" + name,
				Name:      "name-" + name,
			},
			Source: volumegroupsnapshotv1.VolumeGroupSnapshotContentSource{
				GroupSnapshotHandles: &volumegroupsnapshotv1.GroupSnapshotHandles{
					VolumeGroupSnapshotHandle: group.GroupHandle,
					VolumeSnapshotHandles:     group.SnapshotHandles,
				},
			},
		},
	}
	if className != "" {
		content.Spec.VolumeGroupSnapshotClassName = &className
	}
	if _, err := CreateVGSC(ctx, client, content); err != nil && !apierrors.IsAlreadyExists(err) {
		return errors.Wrapf(err, "creating VolumeGroupSnapshotContent %s", name)
	}
	log.Infof("Created temporary VolumeGroupSnapshotContent with DeletionPolicy=Delete for group snapshot %s", group.GroupHandle)

	// The sidecar only deletes the group on the backend once it has set the handle in the status.
	err = wait.PollUntilContextTimeout(ctx, groupSnapshotDeletionPollInterval, timeout, true, func(ctx context.Context) (bool, error) {
		current, err := GetVGSC(ctx, client, name)
		if err != nil {
			return false, err
		}
		return current.Status != nil && current.Status.VolumeGroupSnapshotHandle != nil, nil
	})
	if err != nil {
		// Do not leave a content behind that would later delete the group unexpectedly.
		abandonVGSC(ctx, client, name, log)
		return errors.Wrapf(err, "waiting for VolumeGroupSnapshotContent %s to be synced by the CSI driver", name)
	}

	if err := DeleteVGSC(ctx, client, name); err != nil && !apierrors.IsNotFound(err) {
		return errors.Wrapf(err, "deleting VolumeGroupSnapshotContent %s", name)
	}
	err = wait.PollUntilContextTimeout(ctx, groupSnapshotDeletionPollInterval, timeout, true, func(ctx context.Context) (bool, error) {
		_, err := GetVGSC(ctx, client, name)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	})
	if err != nil {
		return errors.Wrapf(err, "waiting for VolumeGroupSnapshotContent %s to be deleted by the CSI driver", name)
	}

	log.Infof("Deleted group snapshot %s from the storage backend", group.GroupHandle)
	return nil
}

// groupSnapshotClassForDeletion returns the class to set on the temporary content.
// If the class is set, the CSI sidecar must be able to read it, otherwise the
// content is never synced. A class that no longer exists or belongs to another
// driver is therefore left out, the import then runs without credentials.
func groupSnapshotClassForDeletion(ctx context.Context, client crclient.Client, group GroupSnapshotDeletion,
	log logrus.FieldLogger) (string, error) {
	if group.ClassName == "" {
		return "", nil
	}
	class, err := GetVGSClass(ctx, client, group.ClassName)
	if apierrors.IsNotFound(err) {
		log.Warnf("VolumeGroupSnapshotClass %s no longer exists, deleting group snapshot %s without its credentials",
			group.ClassName, group.GroupHandle)
		return "", nil
	}
	if err != nil {
		return "", errors.Wrapf(err, "getting VolumeGroupSnapshotClass %s", group.ClassName)
	}
	if class.Driver != group.Driver {
		log.Warnf("VolumeGroupSnapshotClass %s now belongs to driver %s instead of %s, deleting group snapshot %s without its credentials",
			group.ClassName, class.Driver, group.Driver, group.GroupHandle)
		return "", nil
	}
	return group.ClassName, nil
}

// abandonVGSC removes a temporary content without deleting the group snapshot on the backend.
func abandonVGSC(ctx context.Context, client crclient.Client, name string, log logrus.FieldLogger) {
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		content, err := GetVGSC(ctx, client, name)
		if err != nil {
			return err
		}
		content.Finalizers = nil
		content.Spec.DeletionPolicy = snapshotv1.VolumeSnapshotContentRetain
		_, err = UpdateVGSC(ctx, client, content)
		return err
	})
	if err == nil {
		err = DeleteVGSC(ctx, client, name)
	}
	if err != nil && !apierrors.IsNotFound(err) {
		log.WithError(err).Warnf("Failed to remove temporary VolumeGroupSnapshotContent %s", name)
	}
}

// GroupSnapshotDeletionFromContent builds the group snapshot to delete from a
// VolumeGroupSnapshotContent, usually the one stored in a backup.
func GroupSnapshotDeletionFromContent(content *volumegroupsnapshotv1.VolumeGroupSnapshotContent) GroupSnapshotDeletion {
	group := GroupSnapshotDeletion{Driver: content.Spec.Driver}
	if content.Spec.VolumeGroupSnapshotClassName != nil {
		group.ClassName = *content.Spec.VolumeGroupSnapshotClassName
	}

	if content.Status != nil {
		if content.Status.VolumeGroupSnapshotHandle != nil {
			group.GroupHandle = *content.Status.VolumeGroupSnapshotHandle
		}
		for _, info := range content.Status.VolumeSnapshotInfoList {
			if info.SnapshotHandle != "" {
				group.SnapshotHandles = append(group.SnapshotHandles, info.SnapshotHandle)
			}
		}
	}
	// Pre-provisioned contents only have the handles in their spec.
	if handles := content.Spec.Source.GroupSnapshotHandles; handles != nil {
		if group.GroupHandle == "" {
			group.GroupHandle = handles.VolumeGroupSnapshotHandle
		}
		if len(group.SnapshotHandles) == 0 {
			group.SnapshotHandles = handles.VolumeSnapshotHandles
		}
	}

	for _, key := range []string{VGSCDeletionSecretNameAnnotation, VGSCDeletionSecretNamespaceAnnotation} {
		if value, ok := content.Annotations[key]; ok {
			if group.Annotations == nil {
				group.Annotations = map[string]string{}
			}
			group.Annotations[key] = value
		}
	}
	return group
}
