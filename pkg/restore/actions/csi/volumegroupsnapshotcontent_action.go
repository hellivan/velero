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
	"github.com/sirupsen/logrus"

	velerov1api "github.com/velero-io/velero/pkg/apis/velero/v1"
	"github.com/velero-io/velero/pkg/plugin/velero"
)

// volumeGroupSnapshotContentRestoreItemAction is a Velero restore item action
// plugin for VolumeGroupSnapshotContent. The backed-up content only exists so
// that deleting the backup can delete the group snapshot, it is never restored:
// group members are restored as independent VolumeSnapshots, and restoring a
// content could delete or recreate snapshots that other restores still use.
type volumeGroupSnapshotContentRestoreItemAction struct {
	log logrus.FieldLogger
}

// AppliesTo returns information indicating that the action should be invoked
// while restoring volumegroupsnapshotcontents.groupsnapshot.storage.k8s.io resources.
func (p *volumeGroupSnapshotContentRestoreItemAction) AppliesTo() (velero.ResourceSelector, error) {
	return velero.ResourceSelector{
		IncludedResources: []string{"volumegroupsnapshotcontents.groupsnapshot.storage.k8s.io"},
	}, nil
}

func (p *volumeGroupSnapshotContentRestoreItemAction) Execute(
	input *velero.RestoreItemActionExecuteInput,
) (*velero.RestoreItemActionExecuteOutput, error) {
	p.log.Info("Skipping VolumeGroupSnapshotContent, group snapshots are not restored")
	return &velero.RestoreItemActionExecuteOutput{SkipRestore: true}, nil
}

func (p *volumeGroupSnapshotContentRestoreItemAction) Name() string {
	return "VolumeGroupSnapshotContentRestoreItemAction"
}

func (p *volumeGroupSnapshotContentRestoreItemAction) Progress(
	operationID string,
	restore *velerov1api.Restore,
) (velero.OperationProgress, error) {
	return velero.OperationProgress{}, nil
}

func (p *volumeGroupSnapshotContentRestoreItemAction) Cancel(
	operationID string,
	restore *velerov1api.Restore,
) error {
	return nil
}

func (p *volumeGroupSnapshotContentRestoreItemAction) AreAdditionalItemsReady(
	additionalItems []velero.ResourceIdentifier,
	restore *velerov1api.Restore,
) (bool, error) {
	return true, nil
}

func NewVolumeGroupSnapshotContentRestoreItemAction(logger logrus.FieldLogger) (any, error) {
	return &volumeGroupSnapshotContentRestoreItemAction{logger}, nil
}
