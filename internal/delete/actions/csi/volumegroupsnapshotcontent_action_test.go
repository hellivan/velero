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
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/velero-io/velero/pkg/builder"
	"github.com/velero-io/velero/pkg/plugin/velero"
	velerotest "github.com/velero-io/velero/pkg/test"
)

func TestVGSCDeleteActionAppliesTo(t *testing.T) {
	p := volumeGroupSnapshotContentDeleteItemAction{log: logrus.StandardLogger()}
	selector, err := p.AppliesTo()
	require.NoError(t, err)
	require.Equal(t, []string{"volumegroupsnapshotcontents.groupsnapshot.storage.k8s.io"}, selector.IncludedResources)
}

func TestVGSCDeleteActionSkipsContentOfOtherBackups(t *testing.T) {
	item := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "groupsnapshot.storage.k8s.io/v1beta2",
		"kind":       "VolumeGroupSnapshotContent",
		"metadata":   map[string]any{"name": "foreign"},
		"spec":       map[string]any{"driver": "drv"},
	}}
	p := volumeGroupSnapshotContentDeleteItemAction{
		log:      logrus.StandardLogger(),
		crClient: velerotest.NewFakeControllerRuntimeClientWithVGS(t),
	}
	require.NoError(t, p.Execute(&velero.DeleteItemActionExecuteInput{
		Item:   item,
		Backup: builder.ForBackup("velero", "backup").Result(),
	}))
}
