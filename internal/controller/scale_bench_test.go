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
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	ctrl "sigs.k8s.io/controller-runtime/pkg/reconcile"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/adapters/modelhub"
	"github.com/scclabs/trainjob/internal/adapters/workspace"
	"github.com/scclabs/trainjob/internal/render"
)

const (
	testBenchNS      = "bench-ns"
	testRunningPhase = "Running"
)

func benchScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(trainjobv1alpha1.AddToScheme(s))
	utilruntime.Must(trainerv1alpha1.AddToScheme(s))
	utilruntime.Must(jobsetv1alpha2.AddToScheme(s))
	s.AddKnownTypeWithName(workspace.InstanceTypeGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(
		workspace.InstanceTypeGVK.GroupVersion().WithKind("InstanceTypeList"), &unstructured.UnstructuredList{})
	s.AddKnownTypeWithName(modelhub.ModelCacheGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(modelhub.ModelCacheGVK.GroupVersion().WithKind("ModelCacheList"), &unstructured.UnstructuredList{})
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
			switch l := list.(type) {
			case *trainjobv1alpha1.TrainTaskList:
				if idx, ok := c.indexers[reflect.TypeFor[*trainjobv1alpha1.TrainTask]()]; ok {
					items, err := idx.ByIndex(reqs[0].Field, reqs[0].Value)
					if err != nil {
						return err
					}
					l.Items = make([]trainjobv1alpha1.TrainTask, 0, len(items))
					for _, raw := range items {
						tk := raw.(*trainjobv1alpha1.TrainTask)
						if listOpts.Namespace == "" || tk.Namespace == listOpts.Namespace {
							l.Items = append(l.Items, *tk)
						}
					}
					return nil
				}
			case *corev1.PodList:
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

func makeScaleTasks(n int) []client.Object {
	objs := make([]client.Object, 0, n)
	for i := range n {
		nodeName := fmt.Sprintf("gpu-node-%03d", i%500)
		cacheName := fmt.Sprintf("model-%03d", i%200)
		flavorName := fmt.Sprintf("flavor-%02d", i%50)
		tk := &trainjobv1alpha1.TrainTask{
			Spec: trainjobv1alpha1.TrainTaskSpec{
				Image:           "example/train:v1",
				Command:         []string{testTrainCommand},
				Workers:         2,
				InstanceTypeRef: flavorName,
				ModelMounts: []trainjobv1alpha1.ModelMountSpec{{
					ModelCache: cacheName,
					Namespace:  "modelhub-public",
				}},
			},
			Status: trainjobv1alpha1.TrainTaskStatus{
				Phase: trainjobv1alpha1.PhaseRunning,
				RunID: 1,
				Round: 1,
				Workers: []trainjobv1alpha1.WorkerPod{
					{Name: fmt.Sprintf("task-%05d-node-0-0", i), WorkerIndex: 0, Node: nodeName, Phase: testRunningPhase, Ready: true},
					{Name: fmt.Sprintf("task-%05d-node-0-1", i), WorkerIndex: 1, Node: fmt.Sprintf("gpu-node-%03d", (i+1)%500), Phase: testRunningPhase, Ready: true},
				},
			},
		}
		tk.Name = fmt.Sprintf("task-%05d", i)
		tk.Namespace = testBenchNS
		tk.UID = types.UID(fmt.Sprintf("uid-%05d", i))
		objs = append(objs, tk)
	}
	return objs
}

func buildBenchTaskClient(s *runtime.Scheme, objs []client.Object) *indexedCacheClient {
	base := fake.NewClientBuilder().WithScheme(s).Build()
	ic := newIndexedCacheClient(base)
	ic.addIndexer(&trainjobv1alpha1.TrainTask{}, toolscache.Indexers{
		InstanceTypeIndexField: wrapWithIndex(ExtractInstanceTypeRef),
		ModelCacheIndexField:   wrapWithIndex(ExtractModelCacheRefs),
		WorkerNodeIndexField:   wrapWithIndex(ExtractActiveWorkerNodes),
		GroupIndexField:        wrapWithIndex(ExtractGroupLabel),
	}, objs)
	return ic
}

func BenchmarkMapNodeToTasks(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			s := benchScheme()
			objs := makeScaleTasks(n)
			cl := buildBenchTaskClient(s, objs)
			r := &TrainTaskReconciler{Client: cl, Scheme: s, UseFieldIndex: true}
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

func BenchmarkTasksForModelCache(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			s := benchScheme()
			objs := makeScaleTasks(n)
			cl := buildBenchTaskClient(s, objs)
			r := &TrainTaskReconciler{Client: cl, Scheme: s, UseFieldIndex: true}
			cache := &unstructured.Unstructured{}
			cache.SetGroupVersionKind(modelhub.ModelCacheGVK)
			cache.SetNamespace("modelhub-public")
			cache.SetName("model-007")
			ctx := context.Background()

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				reqs := r.tasksForModelCache(ctx, cache)
				if len(reqs) == 0 {
					b.Fatal("expected matching tasks")
				}
			}
		})
	}
}

func BenchmarkTasksForInstanceType(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			s := benchScheme()
			objs := makeScaleTasks(n)
			cl := buildBenchTaskClient(s, objs)
			r := &TrainTaskReconciler{Client: cl, Scheme: s, UseFieldIndex: true}
			flavor := &unstructured.Unstructured{}
			flavor.SetGroupVersionKind(workspace.InstanceTypeGVK)
			flavor.SetName("flavor-07")
			ctx := context.Background()

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				reqs := r.tasksForFlavor(ctx, flavor)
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
					render.TaskLabel:        taskName,
					render.RoundLabel:       "1",
					render.RunIDLabel:       "1",
					render.TrainerNodeLabel: render.TrainerNodeValue,
				}
				objs = append(objs, pod)
			}
			base := fake.NewClientBuilder().WithScheme(s).Build()
			ic := newIndexedCacheClient(base)
			ic.addIndexer(&corev1.Pod{}, toolscache.Indexers{
				PodTaskRoundIndexField: wrapWithIndex(ExtractPodTaskRound),
			}, objs)
			r := &TrainTaskReconciler{Client: ic, Scheme: s, UseFieldIndex: true}
			tk := &trainjobv1alpha1.TrainTask{}
			tk.Name = "task-00005"
			tk.Namespace = testBenchNS
			tj := &trainerv1alpha1.TrainJob{}
			tj.UID = "uid-tj"
			round := render.Round{RunID: 1, Round: 1}
			ctx := context.Background()

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				pods, err := r.roundPods(ctx, tk, tj, round)
				if err != nil || len(pods) != 2 {
					b.Fatalf("pods=%d err=%v", len(pods), err)
				}
			}
		})
	}
}

func BenchmarkTrainTaskGroupReconcileSteadyState(b *testing.B) {
	for _, n := range []int{100, 256} {
		b.Run(fmt.Sprintf("Trials=%d", n), func(b *testing.B) {
			s := benchScheme()
			members := make([]trainjobv1alpha1.TrainTaskGroupMember, n)
			for i := range n {
				members[i] = trainjobv1alpha1.TrainTaskGroupMember{Name: fmt.Sprintf("m-%d", i)}
			}
			grp := &trainjobv1alpha1.TrainTaskGroup{
				Spec: trainjobv1alpha1.TrainTaskGroupSpec{
					Template: trainjobv1alpha1.TrainTaskSpec{
						Image:   "example/train:v1",
						Command: []string{testTrainCommand},
						Workers: 1,
					},
					Members: members,
				},
			}
			grp.Name = "batch-grp"
			grp.Namespace = testBenchNS
			grp.UID = "uid-grp"
			grp.Generation = 1
			objs := []client.Object{grp}
			for i := range n {
				child := &trainjobv1alpha1.TrainTask{
					Spec: grp.Spec.Template,
					Status: trainjobv1alpha1.TrainTaskStatus{
						Phase: trainjobv1alpha1.PhaseRunning,
					},
				}
				child.Name = fmt.Sprintf("batch-grp-m-%d", i)
				child.Namespace = testBenchNS
				child.Labels = map[string]string{GroupLabel: grp.Name}
				child.OwnerReferences = []metav1.OwnerReference{{
					APIVersion: trainjobv1alpha1.GroupVersion.String(),
					Kind:       "TrainTaskGroup",
					Name:       grp.Name,
					UID:        grp.UID,
					Controller: new(true),
				}}
				objs = append(objs, child)
			}
			cl := fake.NewClientBuilder().
				WithScheme(s).
				WithStatusSubresource(&trainjobv1alpha1.TrainTaskGroup{}).
				WithObjects(objs...).
				Build()
			r := &TrainTaskGroupReconciler{Client: cl, Scheme: s}
			var req ctrl.Request
			req.Namespace = testBenchNS
			req.Name = grp.Name
			ctx := context.Background()
			// Prime group status once.
			if _, err := r.Reconcile(ctx, req); err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := r.Reconcile(ctx, req); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkEqualStatus(b *testing.B) {
	now := metav1.NewTime(time.Now())
	mk := func() *trainjobv1alpha1.TrainTaskStatus {
		return &trainjobv1alpha1.TrainTaskStatus{
			Phase:        trainjobv1alpha1.PhaseRunning,
			RunID:        1,
			Round:        1,
			StartedRound: 1,
			Conditions: []metav1.Condition{
				{Type: ConditionQueued, Status: metav1.ConditionTrue, Reason: ConditionReasonAdmitted, LastTransitionTime: now},
				{Type: ConditionWorkersReady, Status: metav1.ConditionTrue, Reason: "AllRunning", LastTransitionTime: now},
			},
			Workers: []trainjobv1alpha1.WorkerPod{
				{Name: "p0", WorkerIndex: 0, Node: "n0", Phase: testRunningPhase, Ready: true},
				{Name: "p1", WorkerIndex: 1, Node: "n1", Phase: testRunningPhase, Ready: true},
			},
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
