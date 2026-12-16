/*
Copyright 2026.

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

package batch

import (
	"testing"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
)

func FuzzExpandGroup(f *testing.F) {
	f.Add("exp", "m1", "echo hi", "/data")
	f.Add("a-long-group-name", "trial-01", "python train.py", "/dev/shm/bad")
	f.Add("grp", "../escape", "echo", "/models/x")
	f.Fuzz(func(_ *testing.T, grpName, memberName, cmd, mountPath string) {
		grp := &trainingv1alpha1.TrainTaskGroup{
			Name:      grpName,
			Namespace: "ml",
			Spec: trainingv1alpha1.TrainTaskGroupSpec{
				Template: trainingv1alpha1.TrainTaskSpec{
					Image:   "busybox:1.36",
					Command: []string{cmd},
					Workers: 1,
					SharedStorage: []trainingv1alpha1.StorageMount{{
						ClaimName: "pvc",
						MountPath: mountPath,
					}},
				},
				Members: []trainingv1alpha1.TrainTaskGroupMember{{Name: memberName}},
			},
		}
		_, _ = ExpandGroup(grp)
	})
}
