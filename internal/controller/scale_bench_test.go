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

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

const testBenchNS = "bench-ns"

func benchScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(trainingv1alpha1.AddToScheme(s))
	utilruntime.Must(jobsetv1alpha2.AddToScheme(s))
	return s
}

// indexedCacheClient wraps k8s.io/client-go/tools/cache.Indexer per object kind
// to mirror controller-runtime's production informer cache O(1) FieldIndexer lookups.
type indexedCacheClient struct {
	client.Client
	indexers map[reflect.Type]toolscache.Indexer
}

func newIndexedCacheClient(base client.Client) *indexedCacheClient {
	return &indexedCacheClient{
		Client:   base,
		indexers: map[reflect.Type]toolscache.Indexer{},
	}
}

func (c *indexedCacheClient) addIndexer(sample client.Object, indexers toolscache.Indexers, objs []client.Object) {
	idx := toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, indexers)
	for _, o := range objs {
		if reflect.TypeOf(o) == reflect.TypeOf(sample) {
			_ = idx.Add(o)
		}
	}
	c.indexers[reflect.TypeOf(sample)] = idx
}

func (c *indexedCacheClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if idx, ok := c.indexers[reflect.TypeOf(obj)]; ok {
		storeKey := key.Name
		if key.Namespace != "" {
			storeKey = key.Namespace + "/" + key.Name
		}
		item, exists, err := idx.GetByKey(storeKey)
		if err != nil {
			return err
		}
		if !exists {
			return apierrors.NewNotFound(schema.GroupResource{Resource: "objects"}, key.Name)
		}
		reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(item).Elem())
		return nil
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *indexedCacheClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	var listOpts client.ListOptions
	listOpts.ApplyOptions(opts)
	if listOpts.FieldSelector != nil && !listOpts.FieldSelector.Empty() {
		reqs := listOpts.FieldSelector.Requirements()
		if len(reqs) == 1 {
			if l, ok := list.(*corev1.PodList); ok {
				if idx, ok := c.indexers[reflect.TypeFor[*corev1.Pod]()]; ok {
					items, err := idx.ByIndex(reqs[0].Field, reqs[0].Value)
					if err != nil {
						return err
					}
					l.Items = make([]corev1.Pod, 0, len(items))
					for _, raw := range items {
						p := raw.(*corev1.Pod)
						if listOpts.Namespace == "" || p.Namespace == listOpts.Namespace {
							l.Items = append(l.Items, *p)
						}
					}
					return nil
				}
			}
		}
	}
	return c.Client.List(ctx, list, opts...)
}

func wrapWithIndex(fn client.IndexerFunc) toolscache.IndexFunc {
	return func(obj any) ([]string, error) {
		co, ok := obj.(client.Object)
		if !ok {
			return nil, nil
		}
		return fn(co), nil
	}
}

func makeScaleTasks(n int) ([]client.Object, []client.Object) {
	tasks := make([]client.Object, 0, n)
	pods := make([]client.Object, 0, n*2)
	for i := range n {
		nodeName := fmt.Sprintf("gpu-node-%03d", i%500)
		taskName := fmt.Sprintf("task-%05d", i)
		tk := &trainingv1alpha1.TrainTask{
			Name:      taskName,
			Namespace: testBenchNS,
			UID:       types.UID(fmt.Sprintf("uid-%05d", i)),
			Spec: trainingv1alpha1.TrainTaskSpec{
				Image:  testTrainImage,
				Script: testTrainCommand,
				Roles:  []trainingv1alpha1.RoleSpec{{Name: testRoleWorker, Replicas: 2}},
			},
			Status: trainingv1alpha1.TrainTaskStatus{
				Phase: trainingv1alpha1.PhaseRunning,
				RunID: 1,
				Round: 1,
			},
		}
		tasks = append(tasks, tk)

		for idx, host := range []string{nodeName, fmt.Sprintf("gpu-node-%03d", (i+1)%500)} {
			p := &corev1.Pod{
				Name:      fmt.Sprintf("%s-worker-0-%d", taskName, idx),
				Namespace: testBenchNS,
				Labels: map[string]string{
					render.TaskLabel:  taskName,
					render.RunIDLabel: "1",
					render.RoundLabel: "1",
					render.RoleLabel:  testRoleWorker,
				},
				Spec:   corev1.PodSpec{NodeName: host},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			}
			pods = append(pods, p)
		}
	}
	return tasks, pods
}

func buildBenchTaskClient(s *runtime.Scheme, pods []client.Object) *indexedCacheClient {
	base := fake.NewClientBuilder().WithScheme(s).Build()
	ic := newIndexedCacheClient(base)
	ic.addIndexer(&corev1.Pod{}, toolscache.Indexers{
		PodNodeNameIndexField:  wrapWithIndex(ExtractPodNodeName),
		PodTaskRoundIndexField: wrapWithIndex(ExtractPodTaskRound),
	}, pods)
	return ic
}

func BenchmarkMapNodeToTasks(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			s := benchScheme()
			_, pods := makeScaleTasks(n)
			cl := buildBenchTaskClient(s, pods)
			r := &TrainTaskReconciler{Client: cl, Scheme: s}
			node := &corev1.Node{}
			node.Name = "gpu-node-007"
			ctx := context.Background()

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				reqs := r.mapNodeToTasks(ctx, node)
				if len(reqs) == 0 {
					b.Fatal("expected matching tasks")
				}
			}
		})
	}
}

func BenchmarkRoundPods(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			s := benchScheme()
			objs := make([]client.Object, 0, n)
			for i := range n {
				taskName := fmt.Sprintf("task-%05d", i/2)
				pod := &corev1.Pod{}
				pod.Name = fmt.Sprintf("pod-%05d", i)
				pod.Namespace = testBenchNS
				pod.Labels = map[string]string{
					render.TaskLabel:  taskName,
					render.RoundLabel: "1",
					render.RunIDLabel: "1",
					render.RoleLabel:  testRoleWorker,
				}
				objs = append(objs, pod)
			}
			base := fake.NewClientBuilder().WithScheme(s).Build()
			ic := newIndexedCacheClient(base)
			ic.addIndexer(&corev1.Pod{}, toolscache.Indexers{
				PodTaskRoundIndexField: wrapWithIndex(ExtractPodTaskRound),
			}, objs)
			r := &TrainTaskReconciler{Client: ic, Scheme: s}
			tk := &trainingv1alpha1.TrainTask{}
			tk.Name = "task-00005"
			tk.Namespace = testBenchNS
			round := render.Round{RunID: 1, Round: 1}
			ctx := context.Background()

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				pods, err := r.roundPods(ctx, tk, "", round)
				if err != nil || len(pods) != 2 {
					b.Fatalf("pods=%d err=%v", len(pods), err)
				}
			}
		})
	}
}

func BenchmarkEqualStatus(b *testing.B) {
	now := metav1.NewTime(time.Now())
	mk := func() *trainingv1alpha1.TrainTaskStatus {
		return &trainingv1alpha1.TrainTaskStatus{
			Phase:        trainingv1alpha1.PhaseRunning,
			RunID:        1,
			Round:        1,
			StartedRound: 1,
			Conditions: []metav1.Condition{
				{Type: trainingv1alpha1.ConditionAdmitted, Status: metav1.ConditionTrue, Reason: trainingv1alpha1.ConditionReasonAdmitted, LastTransitionTime: now},
				{Type: trainingv1alpha1.ConditionWorkersReady, Status: metav1.ConditionTrue, Reason: "AllRunning", LastTransitionTime: now},
			},
			WorkerSummary: &trainingv1alpha1.WorkerSummary{Total: 2, Running: 2, Ready: 2},
		}
	}
	s1, s2 := mk(), mk()
	s2.Conditions[0].LastTransitionTime = metav1.NewTime(now.Add(time.Second))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if !equalStatus(s1, s2) {
			b.Fatal("expected equal")
		}
	}
}

func BenchmarkUnhealthyNodeCheck(b *testing.B) {
	r := &TrainTaskReconciler{}
	pods := make([]*corev1.Pod, 0, 256)
	for i := range 256 {
		nodeName := fmt.Sprintf("gpu-node-%03d", i)
		r.upsertNodeHealth(&corev1.Node{
			Name: nodeName,
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			},
		})
		pods = append(pods, &corev1.Pod{
			Name:      fmt.Sprintf("pod-%03d", i),
			Namespace: testBenchNS,
			Spec:      corev1.PodSpec{NodeName: nodeName},
		})
	}
	tk := &trainingv1alpha1.TrainTask{Name: "bench-256", Namespace: testBenchNS}
	ctx := context.Background()
	now := time.Now()
	delta := &roundMetricDelta{}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		unhealthy, _ := r.excludeUnhealthyPodNodes(ctx, tk, render.Round{}, pods, now, true, delta)
		if unhealthy {
			b.Fatal("expected all nodes healthy")
		}
	}
}

func BenchmarkRoundPods256(b *testing.B) {
	s := benchScheme()
	objs := make([]client.Object, 0, 256)
	for i := range 256 {
		pod := &corev1.Pod{
			Name:      fmt.Sprintf("big-task-worker-0-%03d", i),
			Namespace: testBenchNS,
			Labels: map[string]string{
				render.TaskLabel:  "big-task",
				render.RoundLabel: "1",
				render.RunIDLabel: "1",
				render.RoleLabel:  testRoleWorker,
			},
			Spec:   corev1.PodSpec{NodeName: fmt.Sprintf("gpu-node-%03d", i)},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		objs = append(objs, pod)
	}
	base := fake.NewClientBuilder().WithScheme(s).Build()
	ic := newIndexedCacheClient(base)
	ic.addIndexer(&corev1.Pod{}, toolscache.Indexers{
		PodTaskRoundIndexField: wrapWithIndex(ExtractPodTaskRound),
	}, objs)
	r := &TrainTaskReconciler{Client: ic, Scheme: s}
	tk := &trainingv1alpha1.TrainTask{Name: "big-task", Namespace: testBenchNS}
	round := render.Round{RunID: 1, Round: 1}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		pods, err := r.roundPods(ctx, tk, "", round)
		if err != nil || len(pods) != 256 {
			b.Fatalf("pods=%d err=%v", len(pods), err)
		}
	}
}

func BenchmarkReconcileRunningSteady(b *testing.B) {
	s := benchScheme()
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	tk := &trainingv1alpha1.TrainTask{
		Name:       "steady-task",
		Namespace:  testBenchNS,
		UID:        "uid-steady",
		Generation: 1,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:  testTrainImage,
			Script: testTrainCommand,
			RunID:  1,
			Roles:  []trainingv1alpha1.RoleSpec{{Name: testRoleWorker, Replicas: 2}},
		},
		Status: trainingv1alpha1.TrainTaskStatus{
			Phase:              trainingv1alpha1.PhaseRunning,
			Message:            "Running",
			RunID:              1,
			Round:              1,
			StartedRound:       1,
			CurrentWorkers:     2,
			ObservedGeneration: 1,
			Roles:              []trainingv1alpha1.RoleStatus{{Name: testRoleWorker, Replicas: 2, Running: 2, Ready: 2}},
			WorkerSummary:      &trainingv1alpha1.WorkerSummary{Total: 2, Running: 2, Ready: 2},
		},
	}
	js := &jobsetv1alpha2.JobSet{
		Name:      render.JobSetName(tk, render.Round{RunID: 1, Round: 1}),
		Namespace: testBenchNS,
		UID:       "uid-js-steady",
		Labels:    render.ObjectLabels(tk.Name, render.Round{RunID: 1, Round: 1}),
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: trainingv1alpha1.GroupVersion.String(),
			Kind:       "TrainTask",
			Name:       tk.Name,
			UID:        tk.UID,
			Controller: new(true),
		}},
	}
	pod0 := &corev1.Pod{
		Name:      "steady-w-0",
		Namespace: testBenchNS,
		Labels: map[string]string{
			render.TaskLabel:  tk.Name,
			render.RunIDLabel: "1",
			render.RoundLabel: "1",
			render.RoleLabel:  testRoleWorker,
		},
		Spec: corev1.PodSpec{NodeName: "gn-0"},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
	pod1 := pod0.DeepCopy()
	pod1.Name = "steady-w-1"
	pod1.Spec.NodeName = "gn-1"

	base := withControllerIndexes(fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&trainingv1alpha1.TrainTask{}).
		WithObjects(tk, js, pod0, pod1)).Build()
	r := &TrainTaskReconciler{
		Client: base,
		Scheme: s,
		Now:    func() time.Time { return now },
	}
	for _, n := range []string{"gn-0", "gn-1"} {
		r.upsertNodeHealth(&corev1.Node{
			Name:   n,
			Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
		})
	}
	req := reconcile.Request{Namespace: testBenchNS, Name: tk.Name}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := r.Reconcile(ctx, req); err != nil {
			b.Fatal(err)
		}
	}
}
