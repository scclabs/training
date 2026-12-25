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

package enhancer

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	k8svalidation "k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/recorder"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	"github.com/scclabs/training/internal/diagnosis"
	"github.com/scclabs/training/internal/inject"
	"github.com/scclabs/training/internal/metrics"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/internal/runtimehelper"
	"github.com/scclabs/training/pkg/naming"
)

const (
	// PodJobSetNameIndexField indexes enhanced JobSet pods by "<namespace>/<jobset-name>".
	PodJobSetNameIndexField = "metadata.labels.enhancer-jobset"

	// ServiceEnhancedJobSetIndexField indexes enhancer-owned Services by "<namespace>/<jobset-name>".
	ServiceEnhancedJobSetIndexField = "metadata.labels.enhancer-service-jobset"

	// PodWorkloadGroupIndexField indexes standalone enhanced pods by "<namespace>/<group-key>".
	PodWorkloadGroupIndexField = "metadata.enhancer-workload-group"

	// EnhancerPodNodeNameIndexField indexes active enhanced pods by spec.nodeName.
	EnhancerPodNodeNameIndexField = "spec.enhancer-nodeName"

	maxDedupEntries = 4096
)

// RegisterFieldIndexes registers O(1) field indexes used by the Enhancer controllers.
func RegisterFieldIndexes(ctx context.Context, indexer client.FieldIndexer) error {
	entries := []struct {
		obj   client.Object
		field string
		fn    client.IndexerFunc
	}{
		{&corev1.Pod{}, PodJobSetNameIndexField, extractEnhancedPodJobSet},
		{&corev1.Service{}, ServiceEnhancedJobSetIndexField, extractEnhancedServiceJobSet},
		{&corev1.Pod{}, PodWorkloadGroupIndexField, extractStandalonePodGroup},
		{&corev1.Pod{}, EnhancerPodNodeNameIndexField, extractEnhancedPodNodeName},
	}
	for _, e := range entries {
		if err := indexer.IndexField(ctx, e.obj, e.field, e.fn); err != nil {
			return err
		}
	}
	return nil
}

func extractEnhancedPodJobSet(rawObj client.Object) []string {
	pod, ok := rawObj.(*corev1.Pod)
	if !ok || IsTrainTaskOwned(pod.ObjectMeta) || pod.Labels[render.ManagedByLabel] != ManagedByValue {
		return nil
	}
	if jsName := pod.Labels[jobsetv1alpha2.JobSetNameKey]; jsName != "" {
		return []string{pod.Namespace + "/" + jsName}
	}
	return nil
}

func extractEnhancedServiceJobSet(rawObj client.Object) []string {
	svc, ok := rawObj.(*corev1.Service)
	if !ok || svc.Labels[render.ManagedByLabel] != ManagedByValue {
		return nil
	}
	if jsName := svc.Labels[EnhancedJobSetLabel]; jsName != "" {
		return []string{svc.Namespace + "/" + jsName}
	}
	return nil
}

func extractStandalonePodGroup(rawObj client.Object) []string {
	pod, ok := rawObj.(*corev1.Pod)
	if !ok || IsTrainTaskOwned(pod.ObjectMeta) || pod.Labels[render.ManagedByLabel] != ManagedByValue {
		return nil
	}
	if pod.Labels[jobsetv1alpha2.JobSetNameKey] != "" {
		return nil
	}
	return []string{pod.Namespace + "/" + StandalonePodGroupKey(pod)}
}

func extractEnhancedPodNodeName(rawObj client.Object) []string {
	pod, ok := rawObj.(*corev1.Pod)
	if !ok || pod.Spec.NodeName == "" || IsTrainTaskOwned(pod.ObjectMeta) ||
		pod.Labels[render.ManagedByLabel] != ManagedByValue {
		return nil
	}
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return nil
	}
	return []string{pod.Spec.NodeName}
}

// StandalonePodGroupKey derives a framework-agnostic peer group key for non-JobSet Pods
// (supporting KubeRay, Volcano, legacy PyTorchJob/MPIJob, ReplicaSets/Jobs, and standalone Pods)
// purely from standard labels and OwnerReferences without importing any external CRD.
func StandalonePodGroupKey(pod *corev1.Pod) string {
	if v := pod.Annotations[AnnWorkloadGroup]; v != "" {
		return "custom:" + v
	}
	if v := pod.Labels[AnnWorkloadGroup]; v != "" {
		return "custom:" + v
	}
	for _, key := range []struct {
		label  string
		prefix string
	}{
		{"ray.io/cluster", "ray:"},
		{"volcano.sh/job-name", "vcjob:"},
		{"training.kubeflow.org/job-name", "kfjob:"},
		{"job-name", "job:"},
	} {
		if v := pod.Labels[key.label]; v != "" {
			return key.prefix + v
		}
	}
	for _, ref := range pod.OwnerReferences {
		if ref.Controller != nil && *ref.Controller {
			return "owner:" + ref.Kind + "/" + ref.Name
		}
	}
	if len(pod.OwnerReferences) > 0 {
		ref := pod.OwnerReferences[0]
		return "owner:" + ref.Kind + "/" + ref.Name
	}
	return "pod:" + pod.Name
}

// boundedDedup tracks recently emitted events and preflight metric recordings with O(1) lookup
// and bounded FIFO eviction so long-lived clusters never leak memory.
type boundedDedup struct {
	mu    sync.Mutex
	seen  map[string]struct{}
	order []string
}

func (d *boundedDedup) Has(key string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, exists := d.seen[key]
	return exists
}

func (d *boundedDedup) MarkOnce(key string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.seen == nil {
		d.seen = make(map[string]struct{}, 128)
		d.order = make([]string, 0, 128)
	}
	if _, exists := d.seen[key]; exists {
		return false
	}
	if len(d.order) >= maxDedupEntries {
		evict := d.order[0]
		d.order = d.order[1:]
		delete(d.seen, evict)
	}
	d.seen[key] = struct{}{}
	d.order = append(d.order, key)
	return true
}

// Reconciler provides side-channel governance for enhanced open-source JobSets
// (auto SSH Secret blind-creation, exposed port Services, in-place preflight anti-poisoning
// diagnosis, grey-fault SuspectedNodeFault events, and node health monitoring).
type Reconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder recorder.EventRecorder
	Options  Options

	MaxConcurrentReconciles int
	DisablePodController    bool
	Now                     func() time.Time

	trackerOnce sync.Once
	nodeTracker diagnosis.NodeHealthTracker
	dedup       boundedDedup
	faultDedup  boundedDedup
}

// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get;list;watch
// +kubebuilder:rbac:groups=jobset.x-k8s.io,resources=jobsets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=create
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *Reconciler) tracker() *diagnosis.NodeHealthTracker {
	r.trackerOnce.Do(func() {
		r.nodeTracker.ConditionRules = r.Options.UnhealthyNodeConditions
		r.nodeTracker.TaintRules = r.Options.UnhealthyNodeTaints
	})
	return &r.nodeTracker
}

func (r *Reconciler) settleWindow() time.Duration {
	if r.Options.PreflightSettleDuration < 0 {
		return 0
	}
	if r.Options.PreflightSettleDuration > 0 {
		return r.Options.PreflightSettleDuration
	}
	return diagnosis.DefaultPreflightSettleWindow
}

// SetupWithManager registers the JobSet Enhancer controller and standalone Pod Enhancer controller.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("training-enhancer")
	}
	if err := RegisterFieldIndexes(context.Background(), mgr.GetFieldIndexer()); err != nil {
		return err
	}
	r.tracker().EnableSnapshot()

	workers := r.MaxConcurrentReconciles
	if workers <= 0 {
		workers = 8
	}

	if err := ctrl.NewControllerManagedBy(mgr).
		For(&jobsetv1alpha2.JobSet{}, builder.WithPredicates(enhancedJobSetPredicate())).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.mapPodToJobSet),
			builder.WithPredicates(enhancedJobSetPodPredicate())).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.mapNodeToJobSets),
			builder.WithPredicates(r.tracker().TransitionPredicate(r.now))).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: workers}).
		Named("enhancer-jobset").
		Complete(r); err != nil {
		return err
	}

	if r.DisablePodController {
		return nil
	}

	podRec := &PodGroupReconciler{parent: r}
	podRec.tracker().EnableSnapshot()
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Pod{}, builder.WithPredicates(enhancedStandalonePodPredicate())).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(podRec.mapNodeToPods),
			builder.WithPredicates(podRec.tracker().TransitionPredicate(r.now))).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: workers}).
		Named("enhancer-pod").
		Complete(podRec)
}

// Reconcile drives side-channel enhancements for one external JobSet without ever mutating its spec or status.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var js jobsetv1alpha2.JobSet
	if err := r.Get(ctx, req.NamespacedName, &js); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !js.DeletionTimestamp.IsZero() || IsTrainTaskJobSet(js.ObjectMeta) ||
		js.Labels[render.ManagedByLabel] != ManagedByValue {
		return ctrl.Result{}, nil
	}

	done := jobSetIsTerminal(&js)

	// 1. Blind-create auto-generated immutable SSH Secret once per JobSet UID while active.
	if secretName := js.Annotations[AutoSSHSecretAnnotation]; !done && secretName != "" && r.Options.AutoSSHSecret {
		sshKey := fmt.Sprintf("auto-ssh/%s/%s", js.UID, secretName)
		if !r.dedup.Has(sshKey) {
			if !isValidAutoSSHSecretName(secretName) {
				logger.Info("Ignored invalid enhancer auto SSH Secret annotation",
					"jobSet", js.Name, "secret", secretName)
				r.dedup.MarkOnce(sshKey)
			} else {
				owner := metav1.OwnerReference{
					APIVersion:         jobsetv1alpha2.GroupVersion.String(),
					Kind:               "JobSet",
					Name:               js.Name,
					UID:                js.UID,
					Controller:         new(false),
					BlockOwnerDeletion: new(false),
				}
				created, err := inject.EnsureAutoSSHSecret(ctx, r.Client, js.Namespace, secretName, map[string]string{
					"app.kubernetes.io/name":      "training",
					"app.kubernetes.io/component": "enhancer-ssh",
					render.ManagedByLabel:         ManagedByValue,
					EnhancedJobSetLabel:           js.Name,
				}, owner)
				if err != nil {
					return ctrl.Result{}, err
				}
				r.dedup.MarkOnce(sshKey)
				if created {
					logger.V(1).Info("Created enhancer auto SSH Secret", "jobSet", js.Name, "secret", secretName)
				}
			}
		}
	}

	// 2. Reconcile exposed port ClusterIP Services (auto-cleanup when terminal or annotation removed).
	// Record any Service error so step 3 (Pod preflight/grey-fault/node-health diagnosis) is never
	// blocked by an invalid port name or transient Service API error.
	var svcErr error
	rawPorts := js.Annotations[AnnExposePorts]
	if done || rawPorts == "" {
		svcErr = r.cleanupJobSetServices(ctx, &js)
	} else if portSpecs, err := ParseExposePorts(rawPorts); err != nil {
		logger.Info("Ignored invalid enhancer expose-ports annotation",
			"jobSet", js.Name, "error", err.Error())
	} else {
		svcErr = r.ensureJobSetServices(ctx, &js, portSpecs)
	}

	// 3. Observe Pods for preflight outcomes, grey faults, and Node health transitions.
	pods, err := r.listJobSetPods(ctx, js.Namespace, js.Name)
	if err != nil {
		return ctrl.Result{}, err
	}
	var requeue time.Duration
	if len(pods) > 0 {
		requeue = r.diagnoseJobSetPods(ctx, &js, pods, done, r.now())
	}
	if svcErr != nil {
		return ctrl.Result{}, svcErr
	}
	if requeue > 0 {
		return ctrl.Result{RequeueAfter: requeue}, nil
	}
	return ctrl.Result{}, nil
}

func (r *Reconciler) diagnoseJobSetPods(
	ctx context.Context,
	js *jobsetv1alpha2.JobSet,
	pods []*corev1.Pod,
	done bool,
	now time.Time,
) time.Duration {
	replicasByRole := make(map[string]int, len(js.Spec.ReplicatedJobs))
	for i := range js.Spec.ReplicatedJobs {
		rj := &js.Spec.ReplicatedJobs[i]
		replicasByRole[rj.Name] = int(replicatedJobTotalPods(rj))
	}
	groupOf := func(p *corev1.Pod) (string, int) {
		role := p.Labels[jobsetv1alpha2.ReplicatedJobNameKey]
		if reps, ok := replicasByRole[role]; ok {
			return role, reps
		}
		return role, 1
	}
	containerOf := func(p *corev1.Pod) string {
		if c := p.Annotations[TargetContainerAnnotation]; c != "" {
			return c
		}
		return naming.ReservedContainerNode
	}

	// Preflight evaluation with settle window and anti-poisoning bounds.
	pfRes := diagnosis.EvaluatePreflightFailures(diagnosis.PreflightEvalInput{
		Pods:               pods,
		WorkloadDone:       done,
		Now:                now,
		SettleWindow:       r.settleWindow(),
		ContainerNameOf:    containerOf,
		GroupOf:            groupOf,
		SuspectIndex:       diagnosis.BuildSuspectIndexWithSubdomain(js.Name, effectiveJobSetSubdomain(js), pods, groupOf),
		ExtraFaultPatterns: r.Options.ExtraNodeFaultPatterns,
	})
	if pfRes.HasFailures {
		if pfRes.SettleWait > 0 {
			return pfRes.SettleWait
		}
		if r.dedup.MarkOnce(fmt.Sprintf("pf-fail/%s/%s", js.UID, pfRes.Primary.Failure.Class)) {
			metrics.RecordEnhancerPreflightResult("JobSet", "failed", pfRes.Primary.Failure.Class)
		}
		if pfRes.ShouldIsolate {
			for _, nodeName := range pfRes.SuspectNodes {
				r.emitSuspectedFault(js, "JobSet", string(js.UID),
					fmt.Sprintf("jobset=%s/%s", js.Namespace, js.Name),
					nodeName, "enhancer-preflight", pfRes.EventReason, pfRes.Summary)
			}
		}
		// Never fall through to grey-fault diagnosis after a preflight failure: healthy peers
		// that timed out waiting on preflight-failed pods must not be blamed for NCCL timeouts.
		if !done {
			return r.checkActivePodNodes(ctx, r.tracker(), js, "JobSet", string(js.UID),
				fmt.Sprintf("jobset=%s/%s", js.Namespace, js.Name), pods, now)
		}
		return 0
	}
	// Record preflight passed once all preflight-enabled pods reach Ready.
	r.maybeRecordJobSetPreflightPassed(js, pods, replicasByRole)

	// Grey hardware/collective fault detection on earliest failed non-preflight container.
	firstFail := diagnosis.ExtractFirstFailure(pods, func(p *corev1.Pod) bool {
		return !podHasStructuredPreflightFailure(p, containerOf(p))
	})
	if firstFail.NodeName != "" &&
		diagnosis.IsSuspectedHardwareOrCommFault(firstFail.Summary, r.Options.ExtraNodeFaultPatterns) {
		r.emitSuspectedFault(js, "JobSet", string(js.UID),
			fmt.Sprintf("jobset=%s/%s", js.Namespace, js.Name),
			firstFail.NodeName, "enhancer", "SuspectedHardwareOrCommFault", firstFail.Summary)
	}

	// Proactive Node health monitoring on active running/pending pods.
	if !done {
		return r.checkActivePodNodes(ctx, r.tracker(), js, "JobSet", string(js.UID),
			fmt.Sprintf("jobset=%s/%s", js.Namespace, js.Name), pods, now)
	}
	return 0
}

func (r *Reconciler) maybeRecordJobSetPreflightPassed(
	js *jobsetv1alpha2.JobSet,
	pods []*corev1.Pod,
	replicasByRole map[string]int,
) {
	var expected int
	for i := range js.Spec.ReplicatedJobs {
		rj := &js.Spec.ReplicatedJobs[i]
		if rj.Template.Spec.Template.Annotations[PreflightEnabledAnnotation] == valTrue {
			expected += replicasByRole[rj.Name]
		}
	}
	if expected == 0 {
		return
	}
	readyCount := 0
	for _, p := range pods {
		if p.Annotations[PreflightEnabledAnnotation] != valTrue {
			continue
		}
		if p.Status.Phase == corev1.PodSucceeded || (p.Status.Phase == corev1.PodRunning && diagnosis.PodReady(p)) {
			readyCount++
		}
	}
	if readyCount >= expected && r.dedup.MarkOnce(fmt.Sprintf("pf-pass/%s", js.UID)) {
		metrics.RecordEnhancerPreflightResult("JobSet", "passed", "all")
	}
}

func (r *Reconciler) checkActivePodNodes(
	ctx context.Context,
	trk *diagnosis.NodeHealthTracker,
	regarding runtime.Object,
	kind, uid, workloadTag string,
	pods []*corev1.Pod,
	now time.Time,
) time.Duration {
	if trk == nil {
		trk = r.tracker()
	}
	var minWait time.Duration
	checked := make(map[string]struct{}, len(pods))
	for _, p := range pods {
		if p.Spec.NodeName == "" || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		if _, dup := checked[p.Spec.NodeName]; dup {
			continue
		}
		entry, ok := trk.CheckEntry(ctx, r.Client, p.Spec.NodeName)
		if !ok {
			checked[p.Spec.NodeName] = struct{}{}
			continue
		}
		unhealthy, wait := diagnosis.EntryHealthForPod(entry, now, p, true)
		if unhealthy {
			checked[p.Spec.NodeName] = struct{}{}
			regardingObj := regarding
			tag := workloadTag
			if regarding == nil {
				regardingObj = p
				tag = fmt.Sprintf("pod=%s/%s", p.Namespace, p.Name)
				if workloadTag != "" {
					tag += " " + workloadTag
				}
			}
			r.emitSuspectedFault(regardingObj, kind, uid, tag,
				p.Spec.NodeName, "enhancer-node-health", "NodeUnhealthy",
				fmt.Sprintf("node %s became unhealthy while hosting active pod %s", p.Spec.NodeName, p.Name))
			continue
		}
		if wait > 0 && (minWait == 0 || wait < minWait) {
			minWait = wait
		}
		if !entry.HasUnhealthyCondition() {
			checked[p.Spec.NodeName] = struct{}{}
		}
	}
	return minWait
}

func (r *Reconciler) emitSuspectedFault(
	regarding runtime.Object,
	kind, uid, workloadTag, nodeName, source, reason, evidence string,
) {
	if nodeName == "" || r.Recorder == nil {
		return
	}
	dedupKey := fmt.Sprintf("fault/%s/%s/%s/%s", kind, uid, nodeName, reason)
	if !r.faultDedup.MarkOnce(dedupKey) {
		return
	}
	related, anns, msg := diagnosis.BuildSuspectedNodeFaultEvent(
		nodeName, workloadTag, source, reason, "", evidence,
	)
	r.Recorder.AnnotatedEventf(
		regarding, related, anns,
		corev1.EventTypeWarning, diagnosis.SuspectedNodeFaultReason, diagnosis.SuspectedNodeFaultReason,
		"%s", msg,
	)
	metrics.RecordEnhancerSuspectedFault(kind, reason)
}

func (r *Reconciler) ensureJobSetServices(
	ctx context.Context,
	js *jobsetv1alpha2.JobSet,
	specs []ExposedPortSpec,
) error {
	desired := BuildJobSetServices(js, specs)
	desiredNames := make(map[string]struct{}, len(desired))
	for _, svc := range desired {
		desiredNames[svc.Name] = struct{}{}
		var existing corev1.Service
		err := r.Get(ctx, client.ObjectKeyFromObject(svc), &existing)
		switch {
		case apierrors.IsNotFound(err):
			if err := r.Create(ctx, svc); err != nil && !apierrors.IsAlreadyExists(err) {
				return fmt.Errorf("create enhancer service %s: %w", svc.Name, err)
			}
		case err != nil:
			return fmt.Errorf("get enhancer service %s: %w", svc.Name, err)
		case existing.Labels[render.ManagedByLabel] == ManagedByValue &&
			existing.Labels[EnhancedJobSetLabel] == js.Name &&
			svcOwnedByJobSet(&existing, js.UID):
			if !apiequality.Semantic.DeepEqual(existing.Spec.Selector, svc.Spec.Selector) ||
				!apiequality.Semantic.DeepEqual(existing.Spec.Ports, svc.Spec.Ports) {
				orig := existing.DeepCopy()
				existing.Spec.Selector = svc.Spec.Selector
				existing.Spec.Ports = svc.Spec.Ports
				if err := r.Patch(ctx, &existing, client.MergeFrom(orig)); err != nil {
					return fmt.Errorf("patch enhancer service %s: %w", svc.Name, err)
				}
			}
		}
	}
	// Garbage-collect stale enhancer Services owned by this JobSet when expose-ports entries are removed.
	var list corev1.ServiceList
	if err := r.List(ctx, &list,
		client.InNamespace(js.Namespace),
		client.MatchingFields{ServiceEnhancedJobSetIndexField: js.Namespace + "/" + js.Name},
	); err != nil {
		return err
	}
	for i := range list.Items {
		svc := &list.Items[i]
		if svc.Labels[render.ManagedByLabel] != ManagedByValue || !svcOwnedByJobSet(svc, js.UID) {
			continue
		}
		if _, keep := desiredNames[svc.Name]; !keep {
			if err := client.IgnoreNotFound(r.Delete(ctx, svc)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *Reconciler) cleanupJobSetServices(ctx context.Context, js *jobsetv1alpha2.JobSet) error {
	var list corev1.ServiceList
	if err := r.List(ctx, &list,
		client.InNamespace(js.Namespace),
		client.MatchingFields{ServiceEnhancedJobSetIndexField: js.Namespace + "/" + js.Name},
	); err != nil {
		return err
	}
	for i := range list.Items {
		svc := &list.Items[i]
		if svc.Labels[render.ManagedByLabel] != ManagedByValue || !svcOwnedByJobSet(svc, js.UID) {
			continue
		}
		if err := client.IgnoreNotFound(r.Delete(ctx, svc)); err != nil {
			return err
		}
	}
	return nil
}

func svcOwnedByJobSet(svc *corev1.Service, jsUID types.UID) bool {
	if jsUID == "" {
		return true
	}
	for _, ref := range svc.OwnerReferences {
		if ref.UID == jsUID {
			return true
		}
	}
	return false
}

func (r *Reconciler) listJobSetPods(ctx context.Context, namespace, jsName string) ([]*corev1.Pod, error) {
	var list corev1.PodList
	if err := r.List(ctx, &list,
		client.InNamespace(namespace),
		client.MatchingFields{PodJobSetNameIndexField: namespace + "/" + jsName},
	); err != nil {
		return nil, err
	}
	out := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, &list.Items[i])
	}
	return out, nil
}

func (r *Reconciler) mapPodToJobSet(_ context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*corev1.Pod)
	if !ok || IsTrainTaskOwned(pod.ObjectMeta) || pod.Labels[render.ManagedByLabel] != ManagedByValue {
		return nil
	}
	if jsName := pod.Labels[jobsetv1alpha2.JobSetNameKey]; jsName != "" {
		return []reconcile.Request{{Namespace: pod.Namespace, Name: jsName}}
	}
	return nil
}

func (r *Reconciler) mapNodeToJobSets(ctx context.Context, obj client.Object) []reconcile.Request {
	var list corev1.PodList
	if err := r.List(ctx, &list, client.MatchingFields{EnhancerPodNodeNameIndexField: obj.GetName()}); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	seen := make(map[types.NamespacedName]struct{}, len(list.Items))
	for i := range list.Items {
		p := &list.Items[i]
		jsName := p.Labels[jobsetv1alpha2.JobSetNameKey]
		if jsName == "" {
			continue
		}
		key := types.NamespacedName{Namespace: p.Namespace, Name: jsName}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		reqs = append(reqs, reconcile.Request{NamespacedName: key})
	}
	return reqs
}

func jobSetIsTerminal(js *jobsetv1alpha2.JobSet) bool {
	for _, c := range js.Status.Conditions {
		if (c.Type == string(jobsetv1alpha2.JobSetCompleted) || c.Type == string(jobsetv1alpha2.JobSetFailed)) &&
			c.Status == metav1.ConditionTrue {
			return true
		}
	}
	return false
}

// PodGroupReconciler performs side-channel preflight anti-poisoning attribution, grey-fault
// detection, and node health monitoring for non-JobSet enhanced Pods (KubeRay, Volcano,
// legacy PyTorchJob/MPIJob, and standalone training Pods).
type PodGroupReconciler struct {
	parent      *Reconciler
	trackerOnce sync.Once
	nodeTracker diagnosis.NodeHealthTracker
}

func (p *PodGroupReconciler) tracker() *diagnosis.NodeHealthTracker {
	p.trackerOnce.Do(func() {
		p.nodeTracker.ConditionRules = p.parent.Options.UnhealthyNodeConditions
		p.nodeTracker.TaintRules = p.parent.Options.UnhealthyNodeTaints
	})
	return &p.nodeTracker
}

// Reconcile diagnoses a standalone enhanced Pod together with its inferred workload peer group.
func (p *PodGroupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	r := p.parent
	var pod corev1.Pod
	if err := r.Get(ctx, req.NamespacedName, &pod); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !pod.DeletionTimestamp.IsZero() || IsTrainTaskOwned(pod.ObjectMeta) ||
		pod.Labels[render.ManagedByLabel] != ManagedByValue ||
		pod.Labels[jobsetv1alpha2.JobSetNameKey] != "" {
		return ctrl.Result{}, nil
	}

	groupKey := StandalonePodGroupKey(&pod)
	var list corev1.PodList
	if err := r.List(ctx, &list,
		client.InNamespace(pod.Namespace),
		client.MatchingFields{PodWorkloadGroupIndexField: pod.Namespace + "/" + groupKey},
	); err != nil {
		return ctrl.Result{}, err
	}
	pods := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		pods = append(pods, &list.Items[i])
	}
	if len(pods) == 0 {
		pods = []*corev1.Pod{&pod}
	}

	now := r.now()
	groupReplicas := max(len(pods), 1)
	groupOf := func(_ *corev1.Pod) (string, int) {
		return groupKey, groupReplicas
	}
	containerOf := func(item *corev1.Pod) string {
		if c := item.Annotations[TargetContainerAnnotation]; c != "" {
			return c
		}
		return naming.ReservedContainerNode
	}

	pfRes := diagnosis.EvaluatePreflightFailures(diagnosis.PreflightEvalInput{
		Pods:               pods,
		WorkloadDone:       allPodsTerminal(pods),
		Now:                now,
		SettleWindow:       r.settleWindow(),
		ContainerNameOf:    containerOf,
		GroupOf:            groupOf,
		SuspectIndex:       diagnosis.BuildSuspectIndex("", pods, groupOf),
		ExtraFaultPatterns: r.Options.ExtraNodeFaultPatterns,
	})
	groupUID := podGroupDedupUID(&pod, groupKey)
	if pfRes.HasFailures {
		if pfRes.SettleWait > 0 {
			return ctrl.Result{RequeueAfter: pfRes.SettleWait}, nil
		}
		if r.dedup.MarkOnce(fmt.Sprintf("pod-pf-fail/%s/%s", groupUID, pfRes.Primary.Failure.Class)) {
			metrics.RecordEnhancerPreflightResult("Pod", "failed", pfRes.Primary.Failure.Class)
		}
		if pfRes.ShouldIsolate {
			for _, nodeName := range pfRes.SuspectNodes {
				targetPod := findGroupPodForFault(pods, pfRes.Primary.Pod, nodeName, &pod)
				r.emitSuspectedFault(targetPod, "Pod", groupUID,
					fmt.Sprintf("pod=%s/%s group=%s", targetPod.Namespace, targetPod.Name, groupKey),
					nodeName, "enhancer-preflight", pfRes.EventReason, pfRes.Summary)
			}
		}
		// Never fall through to grey-fault diagnosis after preflight failure so healthy victim
		// peers hitting NCCL timeout are not falsely reported as bad nodes.
		if wait := r.checkActivePodNodes(ctx, p.tracker(), nil, "Pod", groupUID,
			fmt.Sprintf("group=%s", groupKey),
			pods, now); wait > 0 {
			return ctrl.Result{RequeueAfter: wait}, nil
		}
		return ctrl.Result{}, nil
	}
	if pod.Annotations[PreflightEnabledAnnotation] == valTrue &&
		(pod.Status.Phase == corev1.PodSucceeded || (pod.Status.Phase == corev1.PodRunning && diagnosis.PodReady(&pod))) {
		if r.dedup.MarkOnce(fmt.Sprintf("pod-pf-pass/%s", pod.UID)) {
			metrics.RecordEnhancerPreflightResult("Pod", "passed", "all")
		}
	}

	// Evaluate grey faults across the entire peer group so cascading peer timeouts attribute
	// only the earliest-failing pod's node rather than every victim pod's node.
	firstFail := diagnosis.ExtractFirstFailure(pods, func(item *corev1.Pod) bool {
		return !podHasStructuredPreflightFailure(item, containerOf(item))
	})
	if firstFail.NodeName != "" &&
		diagnosis.IsSuspectedHardwareOrCommFault(firstFail.Summary, r.Options.ExtraNodeFaultPatterns) {
		targetPod := findGroupPodByNameOrNode(pods, firstFail.PodName, firstFail.NodeName, &pod)
		r.emitSuspectedFault(targetPod, "Pod", groupUID,
			fmt.Sprintf("pod=%s/%s group=%s", targetPod.Namespace, targetPod.Name, groupKey),
			firstFail.NodeName, "enhancer", "SuspectedHardwareOrCommFault", firstFail.Summary)
	}

	if wait := r.checkActivePodNodes(ctx, p.tracker(), nil, "Pod", groupUID,
		fmt.Sprintf("group=%s", groupKey),
		pods, now); wait > 0 {
		return ctrl.Result{RequeueAfter: wait}, nil
	}
	return ctrl.Result{}, nil
}

func findGroupPodForFault(pods []*corev1.Pod, primary *corev1.Pod, nodeName string, fallback *corev1.Pod) *corev1.Pod {
	if primary != nil && primary.Spec.NodeName == nodeName {
		return primary
	}
	return findGroupPodByNameOrNode(pods, "", nodeName, fallback)
}

func findGroupPodByNameOrNode(pods []*corev1.Pod, podName, nodeName string, fallback *corev1.Pod) *corev1.Pod {
	if podName != "" {
		for _, item := range pods {
			if item.Name == podName {
				return item
			}
		}
	}
	for _, item := range pods {
		if item.Spec.NodeName == nodeName && item.Status.Phase == corev1.PodFailed {
			return item
		}
	}
	for _, item := range pods {
		if item.Spec.NodeName == nodeName {
			return item
		}
	}
	return fallback
}

func (p *PodGroupReconciler) mapNodeToPods(ctx context.Context, obj client.Object) []reconcile.Request {
	var list corev1.PodList
	if err := p.parent.List(ctx, &list, client.MatchingFields{EnhancerPodNodeNameIndexField: obj.GetName()}); err != nil {
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		pod := &list.Items[i]
		if pod.Labels[jobsetv1alpha2.JobSetNameKey] != "" {
			continue
		}
		reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(pod)})
	}
	return reqs
}

func allPodsTerminal(pods []*corev1.Pod) bool {
	for _, p := range pods {
		if p.Status.Phase != corev1.PodSucceeded && p.Status.Phase != corev1.PodFailed {
			return false
		}
	}
	return len(pods) > 0
}

func enhancedJobSetPredicate() predicate.Predicate {
	isEnhanced := func(obj client.Object) bool {
		if obj == nil {
			return false
		}
		labels := obj.GetLabels()
		return labels[render.ManagedByLabel] == ManagedByValue && labels[render.TaskLabel] == ""
	}
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return isEnhanced(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool { return isEnhanced(e.ObjectNew) },
		DeleteFunc: func(_ event.DeleteEvent) bool { return false },
		GenericFunc: func(_ event.GenericEvent) bool {
			return false
		},
	}
}

func enhancedJobSetPodPredicate() predicate.Predicate {
	return enhancedPodPredicate(true)
}

func enhancedStandalonePodPredicate() predicate.Predicate {
	return enhancedPodPredicate(false)
}

func enhancedPodPredicate(requireJobSet bool) predicate.Predicate {
	match := func(obj client.Object) bool {
		if obj == nil {
			return false
		}
		labels := obj.GetLabels()
		if labels[render.ManagedByLabel] != ManagedByValue || labels[render.TaskLabel] != "" {
			return false
		}
		hasJS := labels[jobsetv1alpha2.JobSetNameKey] != ""
		return hasJS == requireJobSet
	}
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return match(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !match(e.ObjectNew) {
				return false
			}
			oldP, ok1 := e.ObjectOld.(*corev1.Pod)
			newP, ok2 := e.ObjectNew.(*corev1.Pod)
			if !ok1 || !ok2 {
				return true
			}
			return oldP.Status.Phase != newP.Status.Phase ||
				oldP.Spec.NodeName != newP.Spec.NodeName ||
				diagnosis.PodReady(oldP) != diagnosis.PodReady(newP) ||
				!slices.EqualFunc(oldP.Status.ContainerStatuses, newP.Status.ContainerStatuses, containerTermEqual) ||
				!slices.EqualFunc(oldP.Status.InitContainerStatuses, newP.Status.InitContainerStatuses, containerTermEqual)
		},
		DeleteFunc:  func(_ event.DeleteEvent) bool { return false },
		GenericFunc: func(_ event.GenericEvent) bool { return false },
	}
}

func containerTermEqual(a, b corev1.ContainerStatus) bool {
	if a.Ready != b.Ready || a.RestartCount != b.RestartCount {
		return false
	}
	if !termStateEqual(a.State.Terminated, b.State.Terminated) {
		return false
	}
	return termStateEqual(a.LastTerminationState.Terminated, b.LastTerminationState.Terminated)
}

func termStateEqual(a, b *corev1.ContainerStateTerminated) bool {
	if (a == nil) != (b == nil) {
		return false
	}
	if a == nil {
		return true
	}
	return a.ExitCode == b.ExitCode && a.Reason == b.Reason && a.FinishedAt.Equal(&b.FinishedAt)
}

func isValidAutoSSHSecretName(name string) bool {
	return name != "" && len(k8svalidation.IsDNS1123Subdomain(name)) == 0 && strings.Contains(name, "-ssh-")
}

func podHasStructuredPreflightFailure(p *corev1.Pod, containerName string) bool {
	if containerName == "" {
		containerName = naming.ReservedContainerNode
	}
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Name != containerName {
			continue
		}
		term := diagnosis.EffectiveTerminatedState(cs)
		if term != nil && term.ExitCode != 0 {
			if _, ok := runtimehelper.ParsePreflightFailure(term.Message); ok {
				return true
			}
		}
	}
	return false
}

func podGroupDedupUID(pod *corev1.Pod, groupKey string) string {
	// Explicit workload-group and framework-grouped pods share one logical dedup key across peers
	// so reconciling N sibling pods emits one SuspectedNodeFault per faulty node instead of N.
	if strings.HasPrefix(groupKey, "custom:") ||
		strings.HasPrefix(groupKey, "ray:") ||
		strings.HasPrefix(groupKey, "vcjob:") ||
		strings.HasPrefix(groupKey, "kfjob:") {
		return pod.Namespace + "/" + groupKey
	}
	if ref := metav1.GetControllerOf(pod); ref != nil && ref.UID != "" {
		return fmt.Sprintf("%s/%s/%s", pod.Namespace, groupKey, ref.UID)
	}
	for _, ref := range pod.OwnerReferences {
		if ref.UID != "" {
			return fmt.Sprintf("%s/%s/%s", pod.Namespace, groupKey, ref.UID)
		}
	}
	if pod.UID != "" {
		return fmt.Sprintf("%s/%s/%s", pod.Namespace, groupKey, pod.UID)
	}
	return pod.Namespace + "/" + groupKey
}
