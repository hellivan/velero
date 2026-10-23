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

	"github.com/stretchr/testify/require"

	"github.com/velero-io/velero/pkg/plugin/velero"
	velerotest "github.com/velero-io/velero/pkg/test"
)

func TestVGSCRestoreSkipsContent(t *testing.T) {
	action := &volumeGroupSnapshotContentRestoreItemAction{log: velerotest.NewLogger()}

	selector, err := action.AppliesTo()
	require.NoError(t, err)
	require.Equal(t, velero.ResourceSelector{
		IncludedResources: []string{"volumegroupsnapshotcontents.groupsnapshot.storage.k8s.io"},
	}, selector)

	output, err := action.Execute(&velero.RestoreItemActionExecuteInput{})
	require.NoError(t, err)
	require.True(t, output.SkipRestore)
}
