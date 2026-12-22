//go:build contract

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

// Package contract checks the contract between this operator and a real
// kube-apiserver: the CRDs it ships accept and default what it expects, and
// the JobSet objects it renders pass the real JobSet CRD schema.
//
// The fake client used by the unit tests does no schema validation and no
// defaulting, so neither can regress unnoticed there. These tests start only
// an apiserver and etcd (envtest); no controller runs, so they say nothing
// about reconcile behaviour. Run them with `make test-contract`.
package contract

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

const testNamespace = "contract"

var k8sClient client.Client

func TestMain(m *testing.M) { os.Exit(run(m)) }

func run(m *testing.M) int {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		fmt.Fprintln(os.Stderr, "KUBEBUILDER_ASSETS is not set; run these tests through `make test-contract`")
		return 1
	}
	jobSetCRD, err := jobSetCRDPath()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	crdPaths := []string{
		filepath.Join("..", "..", "config", "crd", "bases"),
		jobSetCRD,
	}
	env := &envtest.Environment{
		CRDDirectoryPaths:     crdPaths,
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	if err != nil {
		fmt.Fprintln(os.Stderr, "Failed to start envtest:", err)
		return 1
	}
	defer func() {
		if err := env.Stop(); err != nil {
			fmt.Fprintln(os.Stderr, "Failed to stop envtest:", err)
		}
	}()

	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(trainingv1alpha1.AddToScheme(s))
	utilruntime.Must(jobsetv1alpha2.AddToScheme(s))
	k8sClient, err = client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		fmt.Fprintln(os.Stderr, "Failed to build client:", err)
		return 1
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: testNamespace}}
	if err := k8sClient.Create(context.Background(), ns); err != nil {
		fmt.Fprintln(os.Stderr, "Failed to create namespace:", err)
		return 1
	}
	return m.Run()
}

// jobSetCRDPath locates the JobSet CRD inside the sigs.k8s.io/jobset module
// pinned by go.mod, so the schema under test always matches the Go types the
// operator compiles against.
func jobSetCRDPath() (string, error) {
	out, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "sigs.k8s.io/jobset").Output()
	if err != nil {
		return "", fmt.Errorf("locating the JobSet module: %w", err)
	}
	return filepath.Join(strings.TrimSpace(string(out)), "config", "components", "crd", "bases", "jobset.x-k8s.io_jobsets.yaml"), nil
}

func ctx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return c
}

// renderedTask returns a TrainTask with unified roles[] and native ResourceList.
func renderedTask(
	name string, workers, gpus int32, mutate func(*trainingv1alpha1.TrainTask),
) *trainingv1alpha1.TrainTask {
	res := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("16"),
		corev1.ResourceMemory: resource.MustParse("64Gi"),
	}
	if gpus > 0 {
		res[render.GPUKey] = *resource.NewQuantity(int64(gpus), resource.DecimalSI)
	}
	tk := &trainingv1alpha1.TrainTask{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:        "example/nccl:latest",
			Script:       "echo hello",
			Resources:    res,
			NodeSelector: map[string]string{render.GPULabel: "NVIDIA-A100-SXM4-80GB"},
			Roles:        []trainingv1alpha1.RoleSpec{{Name: "worker", Replicas: workers}},
		},
	}
	if mutate != nil {
		mutate(tk)
	}
	return tk
}

// TestRenderedObjectsPassJobSetSchema creates what the controller renders for
// a range of task shapes against the real JobSet CRD.
func TestRenderedObjectsPassJobSetSchema(t *testing.T) {
	opts := render.Options{
		GPULabels:            []string{"nvidia.com/gpu.product"},
		GPUResourceNames:     []string{"nvidia.com/gpu"},
		TolerationByResource: map[string]string{"nvidia.com/gpu": "nvidia.com/gpu"},
		DefaultEnvByResource: map[string]map[string]string{"nvidia.com/gpu": {"TORCH_NCCL_ASYNC_ERROR_HANDLING": "1"}},
		DefaultWorkerCPU:     "4",
		DefaultWorkerMemory:  "16Gi",
		SharedMemoryRatio:    0.5,
		DefaultQueueName:     "default-queue",
		RDMAResourceName:     "rdma/hca",
		RDMAPerWorker:        1,
	}
	cases := []struct {
		name  string
		task  *trainingv1alpha1.TrainTask
		round render.Round
	}{
		{"single-node", renderedTask("single", 1, 1, nil), render.Round{RunID: 1, Round: 1}},
		{"multi-node-rdma", renderedTask("rdma", 2, 8, func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.RDMA = new(true)
		}), render.Round{RunID: 1, Round: 1}},
		{"rdma-disabled", renderedTask("nordma", 2, 8, func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.RDMA = new(false)
		}), render.Round{RunID: 2, Round: 1}},
		{"restart-with-excluded-nodes", renderedTask("restart", 2, 8, nil),
			render.Round{RunID: 1, Round: 3, RestartCount: 2, ExcludedNodes: []string{"gn-a", "gn-b"}}},
		{"volumes-env-selectors", renderedTask("storage", 1, 1, func(tk *trainingv1alpha1.TrainTask) {
			tk.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{
				{Name: "data", MountPath: "/data", PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}},
				{Name: "cfg", MountPath: "/etc/train", ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "train-cfg"}}},
				{Name: "creds", MountPath: "/etc/creds", Secret: &corev1.SecretVolumeSource{SecretName: "train-secret"}},
				{Name: "scratch", MountPath: "/scratch", EmptyDir: &corev1.EmptyDirVolumeSource{}},
			}
			tk.Spec.Env = []corev1.EnvVar{{Name: "FOO", Value: "bar"}}
			tk.Spec.NodeSelector = map[string]string{"pool": "gpu"}
			tk.Spec.Tolerations = []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpExists}}
			tk.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "regcred"}}
			tk.Spec.WorkingDir = "/workspace"
		}), render.Round{RunID: 1, Round: 1}},
		{"queue-override", renderedTask("queued", 2, 4, func(tk *trainingv1alpha1.TrainTask) {
			tk.Labels = map[string]string{render.QueueNameLabel: "gpu-small"}
		}), render.Round{RunID: 1, Round: 1}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			js := render.JobSet(tc.task, tc.round, opts)
			if err := k8sClient.Create(ctx(t), js); err != nil {
				t.Fatalf("JobSet rejected by the JobSet CRD: %v", err)
			}
		})
	}
}

func newTrainTask(name string, spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": trainingv1alpha1.GroupVersion.String(),
		"kind":       "TrainTask",
		"metadata":   map[string]any{"name": name, "namespace": testNamespace},
		"spec":       spec,
	}}
}

func minimalSpec() map[string]any {
	return map[string]any{
		"image":  "example/train:latest",
		"script": "echo hello",
		"roles": []any{
			map[string]any{
				"name":     "worker",
				"replicas": int64(1),
			},
		},
	}
}

// TestTrainTaskDefaults pins the defaults the controller relies on against a real apiserver.
func TestTrainTaskDefaults(t *testing.T) {
	obj := newTrainTask("defaults", minimalSpec())
	if err := k8sClient.Create(ctx(t), obj); err != nil {
		t.Fatalf("creating a minimal TrainTask: %v", err)
	}
	var got trainingv1alpha1.TrainTask
	if err := k8sClient.Get(ctx(t), client.ObjectKeyFromObject(obj), &got); err != nil {
		t.Fatalf("reading the TrainTask back: %v", err)
	}

	s := got.Spec
	checks := []struct {
		field     string
		got, want any
	}{
		{"desiredTotalWorkers", s.DesiredTotalWorkers(), int32(1)},
		{"effectiveLeaderRole", s.EffectiveLeaderRole(), "worker"},
		{"runID", s.RunID, int32(1)},
		{"suspend", s.Suspend, false},
		{"faultTolerance.autoRestart", s.EffectiveAutoRestart(), true},
		{"faultTolerance.maxRestarts", s.EffectiveMaxRestarts(), int32(10)},
		{"faultTolerance.queueTimeoutSeconds", s.EffectiveQueueTimeoutSeconds(), int64(86400)},
		{"faultTolerance.maxRuntimeSeconds", s.EffectiveMaxRuntimeSeconds(), int64(604800)},
		{"faultTolerance.startupTimeoutSeconds", s.EffectiveStartupTimeoutSeconds(), int64(900)},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("spec.%s defaulted to %v, want %v", c.field, c.got, c.want)
		}
	}

	// Explicit zero FaultTolerance values (including 0 = unlimited timeouts) must preserve false/0.
	explicit := &trainingv1alpha1.TrainTask{
		ObjectMeta: metav1.ObjectMeta{Name: "explicit-no-restart", Namespace: testNamespace},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:   "example/train:latest",
			Command: []string{"echo"},
			Args:    []string{"hello"},
			Roles:   []trainingv1alpha1.RoleSpec{{Name: "worker", Replicas: 1}},
			FaultTolerance: trainingv1alpha1.FaultTolerance{
				AutoRestart:         new(false),
				MaxRestarts:         new(int32(0)),
				QueueTimeoutSeconds: new(int64(0)),
				MaxRuntimeSeconds:   new(int64(0)),
			},
		},
	}
	if err := k8sClient.Create(ctx(t), explicit); err != nil {
		t.Fatalf("creating typed TrainTask with autoRestart=false: %v", err)
	}
	var gotExplicit trainingv1alpha1.TrainTask
	if err := k8sClient.Get(ctx(t), client.ObjectKeyFromObject(explicit), &gotExplicit); err != nil {
		t.Fatalf("reading typed TrainTask back: %v", err)
	}
	if gotExplicit.Spec.EffectiveAutoRestart() ||
		gotExplicit.Spec.FaultTolerance.MaxRestarts == nil || *gotExplicit.Spec.FaultTolerance.MaxRestarts != 0 ||
		gotExplicit.Spec.EffectiveQueueTimeoutSeconds() != 0 ||
		gotExplicit.Spec.EffectiveMaxRuntimeSeconds() != 0 {
		t.Fatalf("explicit zero fields overwritten by apiserver defaults: %+v", gotExplicit.Spec)
	}
}

// TestTrainTaskSchemaRejects checks that schema & CRD CEL markers reject invalid specs in apiserver.
func TestTrainTaskSchemaRejects(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(spec map[string]any)
	}{
		{"missing roles", func(s map[string]any) { delete(s, "roles") }},
		{"empty roles", func(s map[string]any) { s["roles"] = []any{} }},
		{"missing image", func(s map[string]any) { delete(s, "image") }},
		{"empty image", func(s map[string]any) { s["image"] = "" }},
		{"missing execution spec", func(s map[string]any) { delete(s, "script") }},
		{"command and script mutually exclusive", func(s map[string]any) { s["command"] = []any{"echo", "hi"} }},
		{"args and script mutually exclusive", func(s map[string]any) { s["args"] = []any{"--flag"} }},
		{"zero role replicas", func(s map[string]any) {
			s["roles"] = []any{map[string]any{"name": "worker", "replicas": int64(0)}}
		}},
		{"too many role replicas", func(s map[string]any) {
			s["roles"] = []any{map[string]any{"name": "worker", "replicas": int64(257)}}
		}},
		{"zero runID", func(s map[string]any) { s["runID"] = int64(0) }},
		{"masterPort below range", func(s map[string]any) { s["masterPort"] = int64(80) }},
		{"masterPort above range", func(s map[string]any) { s["masterPort"] = int64(70000) }},
		{"negative grace period", func(s map[string]any) { s["terminationGracePeriodSeconds"] = int64(-1) }},
		{"grace period too long", func(s map[string]any) { s["terminationGracePeriodSeconds"] = int64(3601) }},
		{"negative ttl", func(s map[string]any) { s["ttlSecondsAfterFinished"] = int64(-1) }},
		{"description too long", func(s map[string]any) { s["description"] = strings.Repeat("a", 201) }},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := minimalSpec()
			tc.mutate(spec)
			err := k8sClient.Create(ctx(t), newTrainTask(fmt.Sprintf("reject-%d", i), spec))
			if err == nil {
				t.Fatal("the apiserver accepted an invalid TrainTask")
			}
			if !apierrors.IsInvalid(err) {
				t.Fatalf("want an Invalid error, got: %v", err)
			}
		})
	}

	// DNS-1035 leading digit task name must be rejected by object-level CEL.
	if err := k8sClient.Create(ctx(t), newTrainTask("9-leading-digit", minimalSpec())); err == nil || !apierrors.IsInvalid(err) {
		t.Fatalf("leading-digit TrainTask name: got %v, want Invalid", err)
	}
}

// TestTrainTaskCELValidation checks create-time & update-time CRD CEL rules natively in kube-apiserver.
func TestTrainTaskCELValidation(t *testing.T) {
	createRejects := []struct {
		name   string
		mutate func(spec map[string]any)
	}{
		{"reserved TASK_ID env", func(s map[string]any) {
			s["env"] = []any{map[string]any{"name": "TASK_ID", "value": "override"}}
		}},
		{"reserved PET_ prefix env under default rendezvousScope", func(s map[string]any) {
			s["env"] = []any{map[string]any{"name": "PET_NODE_RANK", "value": "0"}}
		}},
		{"reserved JOBSET_DNS_SUBDOMAIN env", func(s map[string]any) {
			s["env"] = []any{map[string]any{"name": "JOBSET_DNS_SUBDOMAIN", "value": "override"}}
		}},
		{"reserved ROLE_LEADER_ADDR env", func(s map[string]any) {
			s["env"] = []any{map[string]any{"name": "ROLE_LEADER_ADDR", "value": "spoof"}}
		}},
		{"envFrom neither ref", func(s map[string]any) {
			s["envFrom"] = []any{map[string]any{"prefix": "APP_"}}
		}},
		{"envFrom both refs", func(s map[string]any) {
			s["envFrom"] = []any{map[string]any{
				"configMapRef": map[string]any{"name": "cm"},
				"secretRef":    map[string]any{"name": "sec"},
			}}
		}},
		{"volume missing source", func(s map[string]any) {
			s["volumes"] = []any{map[string]any{"name": "empty", "mountPath": "/data"}}
		}},
		{"volume multiple sources", func(s map[string]any) {
			s["volumes"] = []any{map[string]any{
				"name":                  "dual",
				"mountPath":             "/data",
				"persistentVolumeClaim": map[string]any{"claimName": "pvc"},
				"emptyDir":              map[string]any{},
			}}
		}},
		{"volume subPath traversal", func(s map[string]any) {
			s["volumes"] = []any{map[string]any{
				"name":                  "data",
				"mountPath":             "/data",
				"subPath":               "../../etc",
				"persistentVolumeClaim": map[string]any{"claimName": "pvc"},
			}}
		}},
		{"volume /dev/shm overlap", func(s map[string]any) {
			s["volumes"] = []any{map[string]any{
				"name":                  "shm",
				"mountPath":             "/dev/shm/cache",
				"persistentVolumeClaim": map[string]any{"claimName": "pvc"},
			}}
		}},
		{"volume unknown role", func(s map[string]any) {
			s["volumes"] = []any{map[string]any{
				"name": "d", "mountPath": "/data", "roles": []any{"ghost"},
				"emptyDir": map[string]any{},
			}}
		}},
		{"workingDir traversal", func(s map[string]any) {
			s["workingDir"] = "/workspace/../etc"
		}},
		{"debug retainOnFailureSeconds too low", func(s map[string]any) {
			s["debug"] = map[string]any{"retainOnFailureSeconds": int64(30)}
		}},
		{"reserved role name pet-worker", func(s map[string]any) {
			s["roles"] = []any{map[string]any{"name": "pet-worker", "replicas": int64(1)}}
		}},
		{"reserved role name role", func(s map[string]any) {
			s["roles"] = []any{map[string]any{"name": "role", "replicas": int64(1)}}
		}},
		{"leaderRole unknown", func(s map[string]any) {
			s["leaderRole"] = "ghost"
		}},
		{"successPolicy unknown targetRole", func(s map[string]any) {
			s["successPolicy"] = map[string]any{"operator": "All", "targetRoles": []any{"ghost"}}
		}},
		{"dependsOn self-dependency", func(s map[string]any) {
			s["roles"] = []any{map[string]any{
				"name": "worker", "replicas": int64(1),
				"dependsOn": []any{map[string]any{"role": "worker", "status": "Ready"}},
			}}
		}},
		{"dependsOn 2-cycle", func(s map[string]any) {
			s["roles"] = []any{
				map[string]any{"name": "a", "replicas": int64(1), "dependsOn": []any{map[string]any{"role": "b", "status": "Ready"}}},
				map[string]any{"name": "b", "replicas": int64(1), "dependsOn": []any{map[string]any{"role": "a", "status": "Ready"}}},
			}
		}},
		{"maxPodFailures without restartPolicy Pod", func(s map[string]any) {
			s["roles"] = []any{map[string]any{"name": "worker", "replicas": int64(1), "maxPodFailures": int64(5)}}
		}},
		{"topology mutually exclusive", func(s map[string]any) {
			s["topology"] = map[string]any{"required": "rack", "unconstrained": true}
		}},
		{"podLabels reserved prefix", func(s map[string]any) {
			s["podLabels"] = map[string]any{"training.scclabs.dev/task": "spoof"}
		}},
		{"sidecar roles unknown role", func(s map[string]any) {
			s["sidecars"] = []any{map[string]any{"name": "tb", "image": "busybox:1.36", "script": "sleep 1", "roles": []any{"ghost"}}}
		}},
		{"sidecar leaderOnly and roles mutually exclusive", func(s map[string]any) {
			s["sidecars"] = []any{map[string]any{"name": "tb", "image": "busybox:1.36", "script": "sleep 1", "leaderOnly": true, "roles": []any{"worker"}}}
		}},
		{"initContainer reserved container name", func(s map[string]any) {
			s["initContainers"] = []any{map[string]any{"name": "training-bootstrap", "image": "busybox:1.36", "script": "echo hi"}}
		}},
		{"exposeTarget without expose=true", func(s map[string]any) {
			s["roles"] = []any{map[string]any{
				"name": "worker", "replicas": int64(1),
				"ports": []any{map[string]any{"name": "rpc", "containerPort": int64(9000), "exposeTarget": "All"}},
			}}
		}},
		{"queueTimeoutSeconds between 1 and 59", func(s map[string]any) {
			s["faultTolerance"] = map[string]any{"queueTimeoutSeconds": int64(30)}
		}},
		{"maxRuntimeSeconds between 1 and 59", func(s map[string]any) {
			s["faultTolerance"] = map[string]any{"maxRuntimeSeconds": int64(30)}
		}},
		{"negative resources.cpu rejected by CRD CEL", func(s map[string]any) {
			s["resources"] = map[string]any{"cpu": "-1"}
		}},
		{"hugepages rejected by CRD CEL", func(s map[string]any) {
			s["resources"] = map[string]any{"hugepages-2Mi": "1Gi"}
		}},
		{"readyCheck empty probe rejected", func(s map[string]any) {
			s["roles"] = []any{map[string]any{
				"name": "worker", "replicas": int64(1),
				"readyCheck": map[string]any{"periodSeconds": int64(5)},
			}}
		}},
		{"ssh unknown serverRole rejected", func(s map[string]any) {
			s["ssh"] = map[string]any{"secretName": "k", "serverRoles": []any{"ghost"}}
		}},
	}
	for i, tc := range createRejects {
		t.Run(tc.name, func(t *testing.T) {
			spec := minimalSpec()
			tc.mutate(spec)
			err := k8sClient.Create(ctx(t), newTrainTask(fmt.Sprintf("cel-create-%d", i), spec))
			if err == nil || !apierrors.IsInvalid(err) {
				t.Fatalf("got err = %v, want Invalid", err)
			}
		})
	}

	// Verify rendezvousScope: None allows overriding MASTER_ADDR in role env!
	noneScope := minimalSpec()
	noneScope["roles"] = []any{map[string]any{
		"name":            "worker",
		"replicas":        int64(1),
		"rendezvousScope": "None",
		"env":             []any{map[string]any{"name": "MASTER_ADDR", "value": "custom-master"}},
	}}
	if err := k8sClient.Create(ctx(t), newTrainTask("cel-rendezvous-none", noneScope)); err != nil {
		t.Fatalf("rendezvousScope=None should permit MASTER_ADDR override, got: %v", err)
	}

	// Update-time CEL transition rules.
	tk := renderedTask("cel-update", 2, 1, func(tk *trainingv1alpha1.TrainTask) {
		tk.Spec.RunID = 2
	})
	if err := k8sClient.Create(ctx(t), tk); err != nil {
		t.Fatalf("create baseline TrainTask: %v", err)
	}

	dec := tk.DeepCopy()
	dec.Spec.RunID = 1
	if err := k8sClient.Update(ctx(t), dec); err == nil || !apierrors.IsInvalid(err) {
		t.Fatalf("decreasing runID: got %v, want Invalid", err)
	}

	// Changing frozen fields at the same runID must be rejected.
	for _, tc := range []struct {
		name   string
		mutate func(*trainingv1alpha1.TrainTask)
	}{
		{"image", func(x *trainingv1alpha1.TrainTask) { x.Spec.Image = "example/other:v2" }},
		{"command", func(x *trainingv1alpha1.TrainTask) { x.Spec.Script = ""; x.Spec.Command = []string{"echo"} }},
		{"args", func(x *trainingv1alpha1.TrainTask) { x.Spec.Script = ""; x.Spec.Args = []string{"--x"} }},
		{"script", func(x *trainingv1alpha1.TrainTask) { x.Spec.Script = "echo changed" }},
		{"roles.replicas", func(x *trainingv1alpha1.TrainTask) { x.Spec.Roles[0].Replicas = 4 }},
		{"resources.cpu", func(x *trainingv1alpha1.TrainTask) { x.Spec.Resources[corev1.ResourceCPU] = resource.MustParse("32") }},
		{"podLabels", func(x *trainingv1alpha1.TrainTask) { x.Spec.PodLabels = map[string]string{"team": "a"} }},
		{"spreadPolicy", func(x *trainingv1alpha1.TrainTask) { x.Spec.SpreadPolicy = trainingv1alpha1.SpreadPolicyNone }},
		{"schedulerName", func(x *trainingv1alpha1.TrainTask) { x.Spec.SchedulerName = "volcano" }},
		{"priorityClassName", func(x *trainingv1alpha1.TrainTask) { x.Spec.PriorityClassName = "high" }},
		{"preStopCommand", func(x *trainingv1alpha1.TrainTask) { x.Spec.PreStopCommand = "echo bye" }},
		{"workingDir", func(x *trainingv1alpha1.TrainTask) { x.Spec.WorkingDir = "/other" }},
		{"masterPort", func(x *trainingv1alpha1.TrainTask) { x.Spec.MasterPort = new(int32(29501)) }},
		{"rdma", func(x *trainingv1alpha1.TrainTask) { x.Spec.RDMA = new(false) }},
		{"volumes", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.Volumes = []trainingv1alpha1.TrainTaskVolume{{
				Name: "mnt", MountPath: "/mnt",
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc"},
			}}
		}},
		{"imagePullSecrets", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "sec"}}
		}},
		{"nodeSelector", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.NodeSelector = map[string]string{"zone": "a"}
		}},
		{"tolerations", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.Tolerations = []corev1.Toleration{{Key: "k", Operator: corev1.TolerationOpExists}}
		}},
		{"env", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.Env = []corev1.EnvVar{{Name: "LR", Value: "1e-3"}}
		}},
		{"envFrom", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.EnvFrom = []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "cm"}}}}
		}},
		{"terminationGracePeriodSeconds", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.TerminationGracePeriodSeconds = new(int64(120))
		}},
		{"debug.retainOnFailureSeconds", func(x *trainingv1alpha1.TrainTask) {
			x.Spec.Debug = &trainingv1alpha1.DebugSpec{RetainOnFailureSeconds: 300}
		}},
	} {
		t.Run("freeze-"+tc.name, func(t *testing.T) {
			cur := &trainingv1alpha1.TrainTask{}
			if err := k8sClient.Get(ctx(t), client.ObjectKeyFromObject(tk), cur); err != nil {
				t.Fatalf("get: %v", err)
			}
			tc.mutate(cur)
			if err := k8sClient.Update(ctx(t), cur); err == nil || !apierrors.IsInvalid(err) {
				t.Fatalf("mutating frozen %s without runID increment: got %v, want Invalid", tc.name, err)
			}
		})
	}

	// Mutable fields + semantically equivalent ResourceList quantities ("16000m" == "16", "65536Mi" == "64Gi")
	// at the same runID must be accepted.
	cur := &trainingv1alpha1.TrainTask{}
	if err := k8sClient.Get(ctx(t), client.ObjectKeyFromObject(tk), cur); err != nil {
		t.Fatalf("get: %v", err)
	}
	cur.Spec.Suspend = true
	cur.Spec.Description = "paused for inspection"
	cur.Spec.Resources[corev1.ResourceCPU] = resource.MustParse("16000m")
	cur.Spec.Resources[corev1.ResourceMemory] = resource.MustParse("65536Mi")
	cur.Spec.FaultTolerance.MaxRestarts = new(int32(5))
	cur.Spec.FaultTolerance.FastFailExitCodes = []int32{2, 127}
	cur.Spec.FaultTolerance.StartupTimeoutSeconds = new(int64(1800))
	cur.Spec.ResumeToken = "resume-1"
	cur.Spec.ExcludedNodes = []string{"gn-bad-01"}
	cur.Spec.Debug = &trainingv1alpha1.DebugSpec{ReleaseToken: "rel-1"}
	if err := k8sClient.Update(ctx(t), cur); err != nil {
		t.Fatalf("mutable / semantically equivalent quantity update rejected: %v", err)
	}

	// Incrementing runID must unlock frozen fields.
	cur.Spec.RunID = 3
	cur.Spec.Image = "example/nccl:v2"
	cur.Spec.Roles[0].Replicas = 4
	if err := k8sClient.Update(ctx(t), cur); err != nil {
		t.Fatalf("rerun with incremented runID rejected: %v", err)
	}
}

// TestRenderedFeaturesPassRealJobSetCRDAndZeroExternalRBAC verifies that all new
// composable mechanisms (dependsOn, readyCheck, rendezvousScope, restartPolicy=Pod,
// hostfile+ssh training-bootstrap & training-sshd, podLabels, securityContext,
// schedulerName, priorityClassName) pass both TrainTask CRD and JobSet v0.13.0 CRD.
func TestRenderedFeaturesPassRealJobSetCRDAndZeroExternalRBAC(t *testing.T) {
	rlhf := &trainingv1alpha1.TrainTask{
		ObjectMeta: metav1.ObjectMeta{Name: "contract-rlhf-dag", Namespace: testNamespace},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image:             "rayproject/ray:2.40.0",
			LeaderRole:        "head",
			SchedulerName:     "default-scheduler",
			PriorityClassName: "high-priority",
			SpreadPolicy:      trainingv1alpha1.SpreadPolicyPreferred,
			PreStopCommand:    "echo flushing checkpoint",
			SecurityContext: &trainingv1alpha1.PodSecurityContextSpec{
				RunAsUser:    new(int64(1000)),
				RunAsGroup:   new(int64(1000)),
				FSGroup:      new(int64(1000)),
				RunAsNonRoot: new(true),
			},
			Checkpoint: &trainingv1alpha1.CheckpointSpec{Dir: "s3://training-ckpts/run-1"},
			SuccessPolicy: &trainingv1alpha1.SuccessPolicySpec{
				Operator:    trainingv1alpha1.SuccessPolicyOperatorAll,
				TargetRoles: []string{"head"},
			},
			Topology: &trainingv1alpha1.TopologySpec{Preferred: "topology.kubernetes.io/zone"},
			Roles: []trainingv1alpha1.RoleSpec{
				{
					// Intentionally declared before head to verify topoSortRoles fixes order for JobSet CRD.
					Name:            "sandbox",
					Replicas:        2,
					Args:            []string{"--head=$(LEADER_ADDR):6379"},
					Resources:       corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")},
					PodLabels:       map[string]string{"pool": "cpu-sandbox"},
					Topology:        &trainingv1alpha1.TopologySpec{Unconstrained: true},
					RendezvousScope: trainingv1alpha1.RendezvousScopeNone,
					RestartPolicy:   trainingv1alpha1.RoleRestartPolicyPod,
					MaxPodFailures:  new(int32(20)),
					DependsOn:       []trainingv1alpha1.RoleDependencySpec{{Role: "head", Status: trainingv1alpha1.RoleDependencyReady}},
				},
				{
					Name:      "head",
					Replicas:  1,
					Script:    "ray start --head --port=6379",
					Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("16Gi")},
					ReadyCheck: &trainingv1alpha1.ReadyCheckSpec{
						TCPSocket: &trainingv1alpha1.TCPSocketProbeSpec{Port: 6379},
					},
					Ports: []trainingv1alpha1.ContainerPortSpec{{Name: "dash", ContainerPort: 8265, AppProtocol: "http", Expose: true}},
				},
				{
					Name:            "actor",
					Replicas:        2,
					Command:         []string{"ray", "start"},
					Args:            []string{"--address=$(LEADER_ADDR):6379"},
					Resources:       corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("16"), corev1.ResourceMemory: resource.MustParse("64Gi"), render.GPUKey: resource.MustParse("4")},
					RendezvousScope: trainingv1alpha1.RendezvousScopeRole,
					DependsOn:       []trainingv1alpha1.RoleDependencySpec{{Role: "head", Status: trainingv1alpha1.RoleDependencyReady}},
					Ports:           []trainingv1alpha1.ContainerPortSpec{{Name: "grpc", ContainerPort: 9000, AppProtocol: "grpc", Expose: true, ExposeTarget: trainingv1alpha1.PortExposeTargetAll}},
				},
			},
			InitContainers: []trainingv1alpha1.InitContainerSpec{{
				Name:   "warm-cache",
				Image:  "busybox:1.36",
				Script: "echo warming",
				Roles:  []string{"actor"},
			}},
			Sidecars: []trainingv1alpha1.SidecarSpec{{
				Name:       "tb",
				Image:      "busybox:1.36",
				Command:    []string{"sleep", "3600"},
				Ports:      []trainingv1alpha1.ContainerPortSpec{{Name: "tb", ContainerPort: 6006, Expose: true}},
				LeaderOnly: true,
				ReadyCheck: &trainingv1alpha1.ReadyCheckSpec{
					HTTPGet: &trainingv1alpha1.HTTPGetProbeSpec{Path: "/healthz", Port: 6006},
				},
			}},
			Volumes: []trainingv1alpha1.TrainTaskVolume{
				{
					Name:                  "actor-data",
					MountPath:             "/data",
					Roles:                 []string{"actor"},
					ReadOnly:              true,
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "actor-pvc"},
				},
				{
					Name:      "sandbox-data",
					MountPath: "/data", // same mountPath allowed on disjoint role!
					Roles:     []string{"sandbox"},
					EmptyDir:  &corev1.EmptyDirVolumeSource{},
				},
			},
		},
	}
	if err := k8sClient.Create(ctx(t), rlhf); err != nil {
		t.Fatalf("create RLHF TrainTask failed: %v", err)
	}
	round := render.Round{RunID: 1, Round: 1}
	js := render.JobSet(rlhf, round, render.Options{})
	if err := k8sClient.Create(ctx(t), js); err != nil {
		t.Fatalf("RLHF JobSet rejected by real JobSet CRD: %v", err)
	}
	svcs, _ := render.TaskServices(rlhf, round)
	for _, svc := range svcs {
		if err := k8sClient.Create(ctx(t), svc); err != nil {
			t.Fatalf("endpoint Service rejected: %v", err)
		}
	}

	// MPI hostfile + ssh (training-bootstrap + training-sshd native sidecar) against real TrainTask & JobSet CRDs.
	mpi := &trainingv1alpha1.TrainTask{
		ObjectMeta: metav1.ObjectMeta{Name: "contract-mpi-ssh", Namespace: testNamespace},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: "example/mpi:latest",
			Hostfile: &trainingv1alpha1.HostfileSpec{
				Format: trainingv1alpha1.HostfileFormatOpenMPI,
				Roles:  []string{"worker"},
			},
			SSH: &trainingv1alpha1.SSHSpec{
				SecretName:  "mpi-ssh-key",
				Port:        2222,
				ServerRoles: []string{"worker"},
			},
			SuccessPolicy: &trainingv1alpha1.SuccessPolicySpec{
				Operator:    trainingv1alpha1.SuccessPolicyOperatorAll,
				TargetRoles: []string{"launcher"},
			},
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:      "worker",
					Replicas:  2,
					Slots:     new(int32(8)),
					Command:   []string{"sleep", "infinity"},
					Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("16"), corev1.ResourceMemory: resource.MustParse("64Gi"), render.GPUKey: resource.MustParse("8")},
				},
				{
					Name:            "launcher",
					Replicas:        1,
					Script:          `mpirun --hostfile "${TRAINING_HOSTFILE}" -np 16 ./allreduce`,
					RendezvousScope: trainingv1alpha1.RendezvousScopeNone,
					Topology:        &trainingv1alpha1.TopologySpec{Unconstrained: true},
					DependsOn:       []trainingv1alpha1.RoleDependencySpec{{Role: "worker", Status: trainingv1alpha1.RoleDependencyReady}},
					Resources:       corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("8Gi")},
				},
			},
		},
	}
	if err := k8sClient.Create(ctx(t), mpi); err != nil {
		t.Fatalf("create MPI TrainTask failed: %v", err)
	}
	mpiJS := render.JobSet(mpi, round, render.Options{})
	if err := k8sClient.Create(ctx(t), mpiJS); err != nil {
		t.Fatalf("MPI JobSet rejected by real JobSet CRD: %v", err)
	}

	// Zero-OpenSSH auto-Secret SSH task (secretName omitted + built-in RuntimeImage) against real CRDs.
	autoSSH := &trainingv1alpha1.TrainTask{
		ObjectMeta: metav1.ObjectMeta{Name: "contract-auto-ssh", Namespace: testNamespace},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: "busybox:1.36",
			Hostfile: &trainingv1alpha1.HostfileSpec{
				Format: trainingv1alpha1.HostfileFormatOpenMPI,
				Roles:  []string{"worker"},
			},
			SSH: &trainingv1alpha1.SSHSpec{
				ServerRoles: []string{"worker"},
				ClientRoles: []string{"launcher"},
			},
			SuccessPolicy: &trainingv1alpha1.SuccessPolicySpec{
				Operator:    trainingv1alpha1.SuccessPolicyOperatorAll,
				TargetRoles: []string{"launcher"},
			},
			Roles: []trainingv1alpha1.RoleSpec{
				{
					Name:      "worker",
					Replicas:  2,
					Command:   []string{"sleep", "infinity"},
					Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m"), corev1.ResourceMemory: resource.MustParse("512Mi")},
				},
				{
					Name:            "launcher",
					Replicas:        1,
					Script:          `ssh -n "${WORKER_HOST}" echo ok`,
					RendezvousScope: trainingv1alpha1.RendezvousScopeNone,
					DependsOn:       []trainingv1alpha1.RoleDependencySpec{{Role: "worker", Status: trainingv1alpha1.RoleDependencyReady}},
					Resources:       corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m"), corev1.ResourceMemory: resource.MustParse("256Mi")},
				},
			},
		},
	}
	if err := k8sClient.Create(ctx(t), autoSSH); err != nil {
		t.Fatalf("create auto-SSH TrainTask failed: %v", err)
	}
	autoSSHJS := render.JobSet(autoSSH, round, render.Options{RuntimeImage: "ghcr.io/scclabs/training:v0.10.0"})
	if err := k8sClient.Create(ctx(t), autoSSHJS); err != nil {
		t.Fatalf("auto-SSH JobSet rejected by real JobSet CRD: %v", err)
	}

	// In-place preflight task (built-in checks + custom script + composite probe) against real CRDs.
	pfTask := &trainingv1alpha1.TrainTask{
		ObjectMeta: metav1.ObjectMeta{Name: "contract-preflight", Namespace: testNamespace},
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: "busybox:1.36",
			Preflight: &trainingv1alpha1.PreflightSpec{
				Roles:          []string{"worker"},
				TimeoutSeconds: 120,
				Checks: &trainingv1alpha1.PreflightBuiltinChecks{
					GPU:     new(false),
					Storage: new(true),
				},
				Script: "echo preflight-ok",
			},
			Roles: []trainingv1alpha1.RoleSpec{{
				Name:      "worker",
				Replicas:  2,
				Script:    "echo train",
				Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m"), corev1.ResourceMemory: resource.MustParse("512Mi")},
			}},
		},
	}
	if err := k8sClient.Create(ctx(t), pfTask); err != nil {
		t.Fatalf("create preflight TrainTask failed: %v", err)
	}
	pfJS := render.JobSet(pfTask, round, render.Options{RuntimeImage: "ghcr.io/scclabs/training:v0.11.2"})
	if err := k8sClient.Create(ctx(t), pfJS); err != nil {
		t.Fatalf("preflight JobSet rejected by real JobSet CRD: %v", err)
	}
	// Verify spec.preflight is frozen within the same runID by real CRD CEL.
	var pfCur trainingv1alpha1.TrainTask
	if err := k8sClient.Get(ctx(t), client.ObjectKeyFromObject(pfTask), &pfCur); err != nil {
		t.Fatalf("get preflight TrainTask: %v", err)
	}
	pfCur.Spec.Preflight.TimeoutSeconds = 240
	if err := k8sClient.Update(ctx(t), &pfCur); err == nil {
		t.Fatal("expected CRD CEL to reject mutating spec.preflight within same runID")
	}
}

// TestHardenedCRDCELRejectsBypassInputs verifies the hardened CEL rules in TrainTask CRD
// against a real kube-apiserver (quantity() zero-bypass, jobset podAnnotations ban,
// workingDir/checkpoint normalization, SSH filename traversal, and rendezvousScope=None spec.env).
func TestHardenedCRDCELRejectsBypassInputs(t *testing.T) {
	badCases := []struct {
		name string
		spec map[string]any
	}{
		{
			name: "cel-zero-cpu-0m",
			spec: map[string]any{
				"image":  "busybox:1.36",
				"script": "echo hi",
				"roles": []any{map[string]any{
					"name": "worker", "replicas": int64(1),
					"resources": map[string]any{"cpu": "0m"},
				}},
			},
		},
		{
			name: "cel-zero-mem-float",
			spec: map[string]any{
				"image":  "busybox:1.36",
				"script": "echo hi",
				"resources": map[string]any{
					"memory": "0.0Gi",
				},
				"roles": []any{map[string]any{"name": "worker", "replicas": int64(1)}},
			},
		},
		{
			name: "cel-podann-jobset",
			spec: map[string]any{
				"image":          "busybox:1.36",
				"script":         "echo hi",
				"podAnnotations": map[string]any{"jobset.sigs.k8s.io/exclusive-topology": "rack"},
				"roles":          []any{map[string]any{"name": "worker", "replicas": int64(1)}},
			},
		},
		{
			name: "cel-workdir-dotdot",
			spec: map[string]any{
				"image":      "busybox:1.36",
				"script":     "echo hi",
				"workingDir": "/workspace/../etc",
				"roles":      []any{map[string]any{"name": "worker", "replicas": int64(1)}},
			},
		},
		{
			name: "cel-ckpt-doubleslash",
			spec: map[string]any{
				"image":      "busybox:1.36",
				"script":     "echo hi",
				"checkpoint": map[string]any{"dir": "/ckpt//run1"},
				"roles":      []any{map[string]any{"name": "worker", "replicas": int64(1)}},
			},
		},
		{
			name: "cel-ssh-traversal",
			spec: map[string]any{
				"image":  "busybox:1.36",
				"script": "echo hi",
				"ssh": map[string]any{
					"secretName":     "my-ssh",
					"privateKeyFile": "../id_rsa",
					"serverRoles":    []any{"worker"},
				},
				"roles": []any{map[string]any{"name": "worker", "replicas": int64(1)}},
			},
		},
		{
			name: "cel-preflight-disabled-with-script",
			spec: map[string]any{
				"image":  "busybox:1.36",
				"script": "echo hi",
				"preflight": map[string]any{
					"disabled": true,
					"script":   "echo bad",
				},
				"roles": []any{map[string]any{"name": "worker", "replicas": int64(1)}},
			},
		},
		{
			name: "cel-preflight-unknown-role",
			spec: map[string]any{
				"image":  "busybox:1.36",
				"script": "echo hi",
				"preflight": map[string]any{
					"roles": []any{"missing"},
				},
				"roles": []any{map[string]any{"name": "worker", "replicas": int64(1)}},
			},
		},
		{
			name: "cel-preflight-reserved-env",
			spec: map[string]any{
				"image":  "busybox:1.36",
				"script": "echo hi",
				"env":    []any{map[string]any{"name": "TRAINING_PREFLIGHT_RESULT_FILE", "value": "/tmp/x"}},
				"roles":  []any{map[string]any{"name": "worker", "replicas": int64(1)}},
			},
		},
	}

	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			obj := newTrainTask(tc.name, tc.spec)
			err := k8sClient.Create(ctx(t), obj)
			if err == nil {
				_ = k8sClient.Delete(ctx(t), obj)
				t.Fatalf("expected CRD CEL to reject %s, but Create succeeded", tc.name)
			}
			if !apierrors.IsInvalid(err) {
				t.Fatalf("expected Invalid error for %s, got %v", tc.name, err)
			}
		})
	}

	// spec.env MASTER_ADDR must be accepted when all roles disable rendezvous.
	allowEnv := newTrainTask("cel-rdzv-none-env", map[string]any{
		"image":  "busybox:1.36",
		"script": "echo hi",
		"env":    []any{map[string]any{"name": "MASTER_ADDR", "value": "custom.local"}},
		"roles": []any{map[string]any{
			"name": "worker", "replicas": int64(1), "rendezvousScope": "None",
		}},
	})
	if err := k8sClient.Create(ctx(t), allowEnv); err != nil {
		t.Fatalf("expected spec.env MASTER_ADDR allowed when all roles have rendezvousScope=None, got %v", err)
	}
	_ = k8sClient.Delete(ctx(t), allowEnv)
}
