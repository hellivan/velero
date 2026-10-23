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

	"github.com/cockroachdb/errors"
	volumegroupsnapshotv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumegroupsnapshot/v1"
	"github.com/sirupsen/logrus"
	"k8s.io/apimachinery/pkg/runtime"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/velero-io/velero/pkg/client"
	plugincommon "github.com/velero-io/velero/pkg/plugin/framework/common"
	"github.com/velero-io/velero/pkg/plugin/velero"
	csiutil "github.com/velero-io/velero/pkg/util/csi"
	kubeutil "github.com/velero-io/velero/pkg/util/kube"
)

// volumeGroupSnapshotContentDeleteItemAction deletes the group snapshots of a backup
// from the storage backend. Members of a group must only be deleted through the group.
type volumeGroupSnapshotContentDeleteItemAction struct {
	log      logrus.FieldLogger
	crClient crclient.Client
}

func (p *volumeGroupSnapshotContentDeleteItemAction) AppliesTo() (velero.ResourceSelector, error) {
	return velero.ResourceSelector{
		IncludedResources: []string{"volumegroupsnapshotcontents.groupsnapshot.storage.k8s.io"},
	}, nil
}

func (p *volumeGroupSnapshotContentDeleteItemAction) Execute(input *velero.DeleteItemActionExecuteInput) error {
	var content volumegroupsnapshotv1.VolumeGroupSnapshotContent
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(input.Item.UnstructuredContent(), &content); err != nil {
		return errors.Wrap(err, "failed to convert VolumeGroupSnapshotContent from unstructured")
	}

	// Do not delete group snapshots taken outside of Velero.
	if !kubeutil.HasBackupLabel(&content.ObjectMeta, input.Backup.Name) {
		p.log.Infof("VolumeGroupSnapshotContent %s was not taken by backup %s, skipping deletion", content.Name, input.Backup.Name)
		return nil
	}

	group := csiutil.GroupSnapshotDeletionFromContent(&content)
	return csiutil.DeleteBackendGroupSnapshot(
		context.TODO(), p.crClient, group, input.Backup.Spec.CSISnapshotTimeout.Duration, p.log)
}

func NewVolumeGroupSnapshotContentDeleteItemAction(f client.Factory) plugincommon.HandlerInitializer {
	return func(logger logrus.FieldLogger) (any, error) {
		crClient, err := f.KubebuilderClient()
		if err != nil {
			return nil, err
		}
		return &volumeGroupSnapshotContentDeleteItemAction{log: logger, crClient: crClient}, nil
	}
}
