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

// Command kubectl-trainjob is a kubectl plugin for managing TrainTask resources
// via declarative spec operations and Workspace-to-TrainTask conversion.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

var (
	workspaceGVK = schema.GroupVersionKind{
		Group: "workspace.scclabs.dev", Version: "v1alpha1", Kind: "Workspace",
	}
	devboxGVK = schema.GroupVersionKind{
		Group: "devbox.scclabs.dev", Version: "v1alpha1", Kind: "DevBox",
	}
)

func main() {
	if err := run(context.Background(), os.Args[1:], os.Stdout, os.Stderr); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

type cliOptions struct {
	kubeconfig string
	namespace  string
	allNS      bool
	rank       int
	role       string
	follow     bool
	tailLines  int64
	taskName   string
	commandStr string
	workers    int
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printUsage(stdout)
		return nil
	}

	subcmd := args[0]
	opts, pos, err := parseSubcmdFlags(subcmd, args[1:], stderr)
	if err != nil {
		return err
	}

	c, kubeClient, defaultNS, err := buildClients(opts.kubeconfig)
	if err != nil {
		return err
	}
	if opts.namespace == "" {
		opts.namespace = defaultNS
	}
	return dispatchSubcmd(ctx, subcmd, opts, pos, c, kubeClient, stdout)
}

func parseSubcmdFlags(subcmd string, args []string, stderr io.Writer) (cliOptions, []string, error) {
	var opts cliOptions
	fs := flag.NewFlagSet("kubectl-trainjob "+subcmd, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&opts.kubeconfig, "kubeconfig", "", "Path to kubeconfig file")
	fs.StringVar(&opts.namespace, "n", "", "Kubernetes namespace")
	fs.StringVar(&opts.namespace, "namespace", "", "Kubernetes namespace")
	if subcmd == "list" || subcmd == "ls" {
		fs.BoolVar(&opts.allNS, "A", false, "List across all namespaces")
		fs.BoolVar(&opts.allNS, "all-namespaces", false, "List across all namespaces")
	}
	if subcmd == "logs" {
		fs.IntVar(&opts.rank, "rank", 0, "Worker rank index to read logs from")
		fs.StringVar(&opts.role, "role", "", "Role name to read logs from (for multi-role tasks)")
		fs.BoolVar(&opts.follow, "f", false, "Follow log stream")
		fs.Int64Var(&opts.tailLines, "tail", 200, "Number of lines from the end of logs")
	}
	if subcmd == "from-workspace" || subcmd == "from-devbox" {
		fs.StringVar(&opts.taskName, "name", "", "Name of the generated TrainTask (defaults to <source>-train)")
		fs.StringVar(&opts.commandStr, "command", "python train.py", "Training startup command")
		fs.IntVar(&opts.workers, "workers", 1, "Number of training workers")
	}
	if err := fs.Parse(reorderFlags(args, fs)); err != nil {
		return opts, nil, err
	}
	return opts, fs.Args(), nil
}

func dispatchSubcmd(
	ctx context.Context,
	subcmd string,
	opts cliOptions,
	pos []string,
	c client.Client,
	kubeClient kubernetes.Interface,
	stdout io.Writer,
) error {
	ns := opts.namespace
	switch subcmd {
	case "list", "ls":
		if opts.allNS {
			ns = ""
		}
		return cmdList(ctx, c, ns, stdout, time.Now())
	case "stop":
		if len(pos) < 1 {
			return fmt.Errorf("usage: kubectl trainjob stop <name> [-n namespace]")
		}
		return cmdStop(ctx, c, ns, pos[0], stdout)
	case "continue":
		if len(pos) < 1 {
			return fmt.Errorf("usage: kubectl trainjob continue <name> [-n namespace]")
		}
		return cmdContinue(ctx, c, ns, pos[0], strconv.FormatInt(time.Now().UnixNano(), 10), stdout)
	case "rerun":
		if len(pos) < 1 {
			return fmt.Errorf("usage: kubectl trainjob rerun <name> [-n namespace]")
		}
		return cmdRerun(ctx, c, ns, pos[0], stdout)
	case "release-debug":
		if len(pos) < 1 {
			return fmt.Errorf("usage: kubectl trainjob release-debug <name> [-n namespace]")
		}
		return cmdReleaseDebug(ctx, c, ns, pos[0], stdout)
	case "exclude-node", "report-node":
		if len(pos) < 2 {
			return fmt.Errorf("usage: kubectl trainjob exclude-node <name> <node-name> [-n namespace]")
		}
		return cmdExcludeNode(ctx, c, ns, pos[0], pos[1], stdout)
	case "report-worker":
		if len(pos) < 2 {
			return fmt.Errorf("usage: kubectl trainjob report-worker <name> <worker-index> [-n namespace]")
		}
		idx, err := strconv.Atoi(pos[1])
		if err != nil || idx < 0 {
			return fmt.Errorf("invalid worker index %q", pos[1])
		}
		return cmdReportWorker(ctx, c, ns, pos[0], idx, stdout)
	case "logs":
		if len(pos) < 1 {
			return fmt.Errorf("usage: kubectl trainjob logs <name> [--role name] [--rank 0] [-f] [-n namespace]")
		}
		return cmdLogs(ctx, c, kubeClient, ns, pos[0], opts.role, opts.rank, opts.follow, opts.tailLines, stdout)
	case "from-workspace":
		if len(pos) < 1 {
			return fmt.Errorf(
				"usage: kubectl trainjob from-workspace <workspace> [--name task] [--command '...'] [--workers 1] [-n ns]",
			)
		}
		return cmdFromWorkspace(
			ctx, c, ns, pos[0], opts.taskName, opts.commandStr, int32(max(opts.workers, 1)), stdout,
		)
	case "from-devbox":
		if len(pos) < 1 {
			return fmt.Errorf(
				"usage: kubectl trainjob from-devbox <devbox> [--name task] [--command '...'] [--workers 1] [-n ns]",
			)
		}
		return cmdFromDevBox(
			ctx, c, ns, pos[0], opts.taskName, opts.commandStr, int32(max(opts.workers, 1)), stdout,
		)
	default:
		return fmt.Errorf("unknown subcommand %q (run with --help for usage)", subcmd)
	}
}

func buildClients(kubeconfig string) (client.Client, kubernetes.Interface, string, error) {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kubeconfig != "" {
		loadingRules.ExplicitPath = kubeconfig
	}
	clientCfg := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, &clientcmd.ConfigOverrides{})
	restCfg, err := clientCfg.ClientConfig()
	if err != nil {
		return nil, nil, "", err
	}
	ns, _, err := clientCfg.Namespace()
	if err != nil || ns == "" {
		ns = "default"
	}
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = trainjobv1alpha1.AddToScheme(scheme)
	c, err := client.New(restCfg, client.Options{Scheme: scheme})
	if err != nil {
		return nil, nil, "", err
	}
	kc, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, nil, "", err
	}
	return c, kc, ns, nil
}

func cmdList(ctx context.Context, c client.Client, namespace string, out io.Writer, now time.Time) error {
	var list trainjobv1alpha1.TrainTaskList
	var opts []client.ListOption
	if namespace != "" {
		opts = append(opts, client.InNamespace(namespace))
	}
	if err := c.List(ctx, &list, opts...); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(
		tw,
		"NAMESPACE\tNAME\tPHASE\tTIER\tWORKERS\tGPUS\tRUN/ROUND\tRESTARTS\tPREEMPTS\tNODEFAILS\tMETERED",
	)
	for i := range list.Items {
		t := &list.Items[i]
		workers := t.Status.CurrentWorkers
		if workers <= 0 {
			workers = t.Spec.DesiredTotalWorkers()
		}
		gpus := render.TotalGPUsForRound(t, render.Round{EffectiveWorkers: workers})
		if len(t.Spec.Roles) == 0 && t.Status.Resources != nil {
			gpus = workers * t.Status.Resources.GPUsPerWorker
		}
		sec, _ := t.Status.LiveMeteredTotals(now)
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\t%d\t%d/%d\t%d\t%d\t%d\t%ds\n",
			t.Namespace, t.Name, t.Status.Phase, t.Spec.EffectiveCapacityType(), workers, gpus,
			t.Spec.RunID, t.Status.Round, t.Status.RestartCount, t.Status.PreemptionCount,
			t.Status.NodeFailureCount, sec)
	}
	return tw.Flush()
}

func cmdStop(ctx context.Context, c client.Client, namespace, name string, out io.Writer) error {
	var task trainjobv1alpha1.TrainTask
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &task); err != nil {
		return err
	}
	orig := task.DeepCopy()
	task.Spec.Suspend = true
	if err := c.Patch(ctx, &task, client.MergeFrom(orig)); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "traintask.trainjob.scclabs.dev/%s suspended\n", name)
	return nil
}

func cmdContinue(ctx context.Context, c client.Client, namespace, name, token string, out io.Writer) error {
	var task trainjobv1alpha1.TrainTask
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &task); err != nil {
		return err
	}
	orig := task.DeepCopy()
	task.Spec.Suspend = false
	if task.Status.Phase.IsTerminal() && task.Status.Phase != trainjobv1alpha1.PhaseStopped {
		task.Spec.ResumeToken = token
	}
	if err := c.Patch(ctx, &task, client.MergeFrom(orig)); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "traintask.trainjob.scclabs.dev/%s continued\n", name)
	return nil
}

func cmdRerun(ctx context.Context, c client.Client, namespace, name string, out io.Writer) error {
	var task trainjobv1alpha1.TrainTask
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &task); err != nil {
		return err
	}
	orig := task.DeepCopy()
	task.Spec.Suspend = false
	task.Spec.RunID = max(task.Spec.RunID, task.Status.RunID) + 1
	if task.Spec.Debug != nil {
		task.Spec.Debug.Release = false
	}
	if err := c.Patch(ctx, &task, client.MergeFrom(orig)); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "traintask.trainjob.scclabs.dev/%s rerun scheduled (runID=%d)\n", name, task.Spec.RunID)
	return nil
}

func cmdReleaseDebug(ctx context.Context, c client.Client, namespace, name string, out io.Writer) error {
	var task trainjobv1alpha1.TrainTask
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &task); err != nil {
		return err
	}
	orig := task.DeepCopy()
	if task.Spec.Debug == nil {
		task.Spec.Debug = &trainjobv1alpha1.DebugSpec{}
	}
	task.Spec.Debug.Release = true
	if err := c.Patch(ctx, &task, client.MergeFrom(orig)); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "traintask.trainjob.scclabs.dev/%s debug hold released\n", name)
	return nil
}

func cmdExcludeNode(ctx context.Context, c client.Client, namespace, name, nodeName string, out io.Writer) error {
	var task trainjobv1alpha1.TrainTask
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &task); err != nil {
		return err
	}
	orig := task.DeepCopy()
	if !slices.Contains(task.Spec.ExcludedNodes, nodeName) {
		task.Spec.ExcludedNodes = append(task.Spec.ExcludedNodes, nodeName)
	}
	if err := c.Patch(ctx, &task, client.MergeFrom(orig)); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "traintask.trainjob.scclabs.dev/%s excluded node %s\n", name, nodeName)
	return nil
}

func cmdReportWorker(
	ctx context.Context, c client.Client, namespace, name string, workerIndex int, out io.Writer,
) error {
	var task trainjobv1alpha1.TrainTask
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &task); err != nil {
		return err
	}
	var nodeName string
	for _, w := range task.Status.Workers {
		if int(w.WorkerIndex) == workerIndex && w.Node != "" {
			nodeName = w.Node
			break
		}
	}
	if nodeName == "" {
		return fmt.Errorf("worker index %d has no scheduled node on TrainTask %s/%s", workerIndex, namespace, name)
	}
	return cmdExcludeNode(ctx, c, namespace, name, nodeName, out)
}

func cmdLogs(ctx context.Context, c client.Client, kc kubernetes.Interface, namespace, name, role string,
	rank int, follow bool, tailLines int64, out io.Writer) error {
	var task trainjobv1alpha1.TrainTask
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &task); err != nil {
		return err
	}
	var podName string
	for _, w := range task.Status.Workers {
		if role != "" && w.Role != role {
			continue
		}
		if int(w.WorkerIndex) == rank && w.Name != "" {
			podName = w.Name
			break
		}
	}
	if podName == "" {
		var pods corev1.PodList
		match := client.MatchingLabels{render.TaskLabel: name}
		if role != "" {
			match[render.RoleLabel] = role
		}
		if err := c.List(ctx, &pods, client.InNamespace(namespace), match); err != nil {
			return err
		}
		rankStr := strconv.Itoa(rank)
		for i := range pods.Items {
			if pods.Items[i].Annotations["batch.kubernetes.io/job-completion-index"] == rankStr {
				podName = pods.Items[i].Name
				break
			}
		}
		if podName == "" && len(pods.Items) > 0 && rank == 0 {
			podName = pods.Items[0].Name
		}
	}
	if podName == "" {
		return fmt.Errorf("no worker pod found for TrainTask %s/%s role=%q rank=%d", namespace, name, role, rank)
	}
	opts := &corev1.PodLogOptions{
		Container: render.NodeContainerName,
		Follow:    follow,
	}
	if tailLines > 0 {
		opts.TailLines = &tailLines
	}
	stream, err := kc.CoreV1().Pods(namespace).GetLogs(podName, opts).Stream(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = stream.Close() }()
	_, err = io.Copy(out, stream)
	return err
}

func cmdFromWorkspace(
	ctx context.Context,
	c client.Client,
	namespace, wsName, taskName, commandStr string,
	workers int32,
	out io.Writer,
) error {
	ws := &unstructured.Unstructured{}
	ws.SetGroupVersionKind(workspaceGVK)
	// Workspace CRDs in scclabs are cluster-scoped; fall back to namespaced lookup for flexibility.
	if err := c.Get(ctx, types.NamespacedName{Name: wsName}, ws); err != nil {
		if errNS := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: wsName}, ws); errNS != nil {
			return fmt.Errorf("read Workspace %s: %w", wsName, err)
		}
	}
	targetNS := namespace
	if statusNS, _, _ := unstructured.NestedString(ws.Object, "status", "namespace"); statusNS != "" {
		targetNS = statusNS
	}
	image, _, _ := unstructured.NestedString(ws.Object, "spec", "image")
	instanceType := firstNonEmpty(
		nestedString(ws.Object, "spec", "compute", "defaultInstanceType"),
		nestedString(ws.Object, "spec", "instanceTypeRef"),
		nestedString(ws.Object, "spec", "instanceType"),
	)
	queueName := firstNonEmpty(
		nestedString(ws.Object, "status", "localQueue"),
		nestedString(ws.Object, "spec", "compute", "defaultQueue"),
	)
	workingDir, _, _ := unstructured.NestedString(ws.Object, "spec", "workingDir")
	storage := extractStorageMounts(ws.Object)
	return writeGeneratedTask(
		"Workspace "+wsName, targetNS, wsName, taskName, image, commandStr,
		instanceType, workingDir, queueName, workers, storage, out,
	)
}

func cmdFromDevBox(
	ctx context.Context,
	c client.Client,
	namespace, dbName, taskName, commandStr string,
	workers int32,
	out io.Writer,
) error {
	db := &unstructured.Unstructured{}
	db.SetGroupVersionKind(devboxGVK)
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: dbName}, db); err != nil {
		return fmt.Errorf("read DevBox %s/%s: %w", namespace, dbName, err)
	}
	image := firstNonEmpty(
		nestedString(db.Object, "spec", "image"),
		nestedString(db.Object, "status", "activeImage"),
	)
	labels := db.GetLabels()
	instanceType := firstNonEmpty(
		nestedString(db.Object, "spec", "scheduling", "instanceType"),
		nestedString(db.Object, "spec", "instanceTypeRef"),
		labels[render.LabelInstanceType],
	)
	queueName := labels[render.QueueNameLabel]
	workingDir, _, _ := unstructured.NestedString(db.Object, "spec", "workingDir")
	storage := extractStorageMounts(db.Object)
	return writeGeneratedTask(
		"DevBox "+dbName, namespace, dbName, taskName, image, commandStr,
		instanceType, workingDir, queueName, workers, storage, out,
	)
}

func nestedString(obj map[string]any, fields ...string) string {
	v, _, _ := unstructured.NestedString(obj, fields...)
	return v
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func extractStorageMounts(obj map[string]any) []trainjobv1alpha1.StorageMount {
	var storage []trainjobv1alpha1.StorageMount
	vols, found, _ := unstructured.NestedSlice(obj, "spec", "volumes")
	if !found {
		return nil
	}
	for _, item := range vols {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		claim, _ := m["claimName"].(string)
		if claim == "" {
			if pvc, ok := m["persistentVolumeClaim"].(map[string]any); ok {
				claim, _ = pvc["claimName"].(string)
			}
		}
		mp, _ := m["mountPath"].(string)
		ro, _ := m["readOnly"].(bool)
		sp, _ := m["subPath"].(string)
		if claim != "" && mp != "" {
			storage = append(storage, trainjobv1alpha1.StorageMount{
				ClaimName: claim, MountPath: mp, ReadOnly: ro, SubPath: sp,
			})
		}
	}
	return storage
}

func writeGeneratedTask(
	sourceDesc, namespace, srcName, taskName, image, commandStr, instanceType, workingDir, queueName string,
	workers int32,
	storage []trainjobv1alpha1.StorageMount,
	out io.Writer,
) error {
	if taskName == "" {
		taskName = srcName + "-train"
	}
	var labels map[string]string
	if queueName != "" {
		labels = map[string]string{render.QueueNameLabel: queueName}
	}
	task := &trainjobv1alpha1.TrainTask{
		APIVersion: trainjobv1alpha1.GroupVersion.String(),
		Kind:       "TrainTask",
		Name:       taskName,
		Namespace:  namespace,
		Labels:     labels,
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Description:     "Generated from " + sourceDesc,
			Image:           image,
			Command:         []string{commandStr},
			Workers:         workers,
			InstanceTypeRef: instanceType,
			WorkingDir:      workingDir,
			SharedStorage:   storage,
			FaultTolerance: trainjobv1alpha1.FaultTolerance{
				AutoRestart: true,
				MaxRestarts: 10,
			},
		},
	}
	raw, err := yaml.Marshal(task)
	if err != nil {
		return err
	}
	_, err = out.Write(raw)
	return err
}

func printUsage(out io.Writer) {
	lines := []string{
		"kubectl-trainjob — Manage TrainTask workloads declaratively",
		"",
		"Usage:",
		"  kubectl trainjob list [-n namespace | -A]",
		"  kubectl trainjob stop <name> [-n namespace]",
		"  kubectl trainjob continue <name> [-n namespace]",
		"  kubectl trainjob rerun <name> [-n namespace]",
		"  kubectl trainjob release-debug <name> [-n namespace]",
		"  kubectl trainjob exclude-node <name> <node-name> [-n namespace]",
		"  kubectl trainjob report-worker <name> <worker-index> [-n namespace]",
		"  kubectl trainjob logs <name> [--role name] [--rank 0] [-f] [--tail 200] [-n namespace]",
		"  kubectl trainjob from-workspace <workspace> [--name task] [--command '...'] [--workers 1] [-n namespace]",
		"  kubectl trainjob from-devbox <devbox> [--name task] [--command '...'] [--workers 1] [-n namespace]",
	}
	_, _ = fmt.Fprintln(out, strings.Join(lines, "\n"))
}

func reorderFlags(args []string, fs *flag.FlagSet) []string {
	var flags, pos []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			pos = append(pos, args[i+1:]...)
			break
		}
		if strings.HasPrefix(a, "-") && a != "-" {
			flags = append(flags, a)
			if !strings.Contains(a, "=") {
				name := strings.TrimLeft(a, "-")
				if f := fs.Lookup(name); f != nil {
					if bf, ok := f.Value.(interface{ IsBoolFlag() bool }); !ok || !bf.IsBoolFlag() {
						if i+1 < len(args) {
							i++
							flags = append(flags, args[i])
						}
					}
				}
			}
			continue
		}
		pos = append(pos, a)
	}
	return append(flags, pos...)
}
