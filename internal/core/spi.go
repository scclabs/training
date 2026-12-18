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

// Package core defines the zero-external-dependency domain models and pluggable
// extension interfaces (SPI) used by the Training execution kernel.
package core

import "context"

// SuspectedNodeEvent captures a suspected node/fabric fault detected by the kernel.
type SuspectedNodeEvent struct {
	TaskNamespace string
	TaskName      string
	RunID         int32
	Round         int32
	NodeName      string
	Source        string
	Reason        string
	Evidence      string
}

// FaultSink optionally forwards suspected node/fabric fault events to an external
// node health system. The default NoopFaultSink relies solely on standard K8s Events
// (SuspectedNodeFault with Related: Node).
type FaultSink interface {
	ReportSuspectedNode(ctx context.Context, ev SuspectedNodeEvent) error
}

// NoopFaultSink is the zero-dependency default FaultSink.
type NoopFaultSink struct{}

// ReportSuspectedNode is a no-op because the core controller already emits
// standard Kubernetes Events and structured audit logs.
func (NoopFaultSink) ReportSuspectedNode(context.Context, SuspectedNodeEvent) error { return nil }
