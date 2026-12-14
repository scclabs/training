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

package controller

// Fixture literals shared by the TrainTaskGroup and BenchmarkSuite unit tests.
const (
	testTrainTaskKind  = "TrainTask"
	testWorkspaceLabel = "workspace.scclabs.dev/name"
	testQueueName      = "gpu-q"
	testPriorityHigh   = "high"
	testNoteKey        = "note"
	testInstanceType   = "gpu.h100.8x"
	testSuiteName      = "nccl"
	testBenchCommand   = "all_reduce_perf -b 1M"
	testTrainCommand   = "python train.py"
	testStepTaskW1     = "s-w1"
	testEffBase        = "100.00"
	testEff90          = "90.00"
	testLR1e4          = "1e-4"
	testLR1e3          = "1e-3"
	testLR3e4          = "3e-4"
	testPriorityKey    = "kueue.x-k8s.io/priority"
	testHoldFinalizer  = "test/hold"
	testUserPinnedNode = "user-pinned-1"
)
