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

// Command kubectl-training is a standalone kubectl plugin for managing TrainTask
// resources via declarative spec operations and standard Kubernetes Pod conversion.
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
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
	"github.com/scclabs/training/pkg/naming"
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
	fs := flag.NewFlagSet("kubectl-training "+subcmd, flag.ContinueOnError)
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
	if subcmd == "report-worker" {
		fs.StringVar(&opts.role, "role", "", "Role name of the worker (for multi-role tasks)")
	}
	if subcmd == "from-pod" {
		fs.StringVar(&opts.taskName, "name", "", "Name of the generated TrainTask (defaults to <pod>-train)")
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
			return fmt.Errorf("usage: kubectl training stop <name> [-n namespace]")
		}
		return cmdStop(ctx, c, ns, pos[0], stdout)
	case "continue":
		if len(pos) < 1 {
			return fmt.Errorf("usage: kubectl training continue <name> [-n namespace]")
		}
		return cmdContinue(ctx, c, ns, pos[0], strconv.FormatInt(time.Now().UnixNano(), 10), stdout)
	case "rerun":
		if len(pos) < 1 {
			return fmt.Errorf("usage: kubectl training rerun <name> [-n namespace]")
		}
		return cmdRerun(ctx, c, ns, pos[0], stdout)
	case "release-debug":
		if len(pos) < 1 {
			return fmt.Errorf("usage: kubectl training release-debug <name> [-n namespace]")
		}
		return cmdReleaseDebug(ctx, c, ns, pos[0], stdout)
	case "exclude-node", "report-node":
		if len(pos) < 2 {
			return fmt.Errorf("usage: kubectl training exclude-node <name> <node-name> [-n namespace]")
		}
		return cmdExcludeNode(ctx, c, ns, pos[0], pos[1], stdout)
	case "report-worker":
		if len(pos) < 2 {
			return fmt.Errorf(
				"usage: kubectl training report-worker <name> <worker-index> [--role name] [-n namespace]",
			)
		}
		idx, err := strconv.Atoi(pos[1])
		if err != nil || idx < 0 {
			return fmt.Errorf("invalid worker index %q", pos[1])
		}
		return cmdReportWorker(ctx, c, ns, pos[0], opts.role, idx, stdout)
	case "logs":
		if len(pos) < 1 {
			return fmt.Errorf(
				"usage: kubectl training logs <name> [--role name] [--rank 0] [-f] [-n namespace]",
			)
		}
		return cmdLogs(ctx, c, kubeClient, ns, pos[0], opts.role, opts.rank, opts.follow, opts.tailLines, stdout)
	case "from-pod":
		if len(pos) < 1 {
			return fmt.Errorf(
				"usage: kubectl training from-pod <pod> [--name task] [--command '...'] [--workers 1] [-n ns]",
			)
		}
		return cmdFromPod(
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
	_ = trainingv1alpha1.AddToScheme(scheme)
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
	var list trainingv1alpha1.TrainTaskList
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
		gpus := displayTaskGPUs(t, workers)
		sec, _ := t.Status.LiveMeteredTotals(now)
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\t%d\t%d/%d\t%d\t%d\t%d\t%ds\n",
			t.Namespace, t.Name, t.Status.Phase, t.Spec.EffectiveCapacityType(), workers, gpus,
			t.Spec.RunID, t.Status.Round, t.Status.RestartCount, t.Status.PreemptionCount,
			t.Status.NodeFailureCount, sec)
	}
	return tw.Flush()
}

func displayTaskGPUs(t *trainingv1alpha1.TrainTask, workers int32) int32 {
	if t.Status.ResolvedTotalGPUs > 0 {
		return t.Status.ResolvedTotalGPUs
	}
	if n := len(t.Status.Segments); n > 0 {
		if g := t.Status.Segments[n-1].EffectiveTotalGPUs(); g > 0 {
			return int32(g)
		}
	}
	if len(t.Spec.Roles) == 0 && t.Status.Resources != nil {
		return workers * t.Status.Resources.GPUsPerWorker
	}
	return render.TotalGPUsForRound(t, render.Round{EffectiveWorkers: workers})
}

func cmdStop(ctx context.Context, c client.Client, namespace, name string, out io.Writer) error {
	var task trainingv1alpha1.TrainTask
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &task); err != nil {
		return err
	}
	orig := task.DeepCopy()
	task.Spec.Suspend = true
	if err := c.Patch(ctx, &task, client.MergeFrom(orig)); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "traintask.training.scclabs.dev/%s suspended\n", name)
	return nil
}

func cmdContinue(ctx context.Context, c client.Client, namespace, name, token string, out io.Writer) error {
	var task trainingv1alpha1.TrainTask
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &task); err != nil {
		return err
	}
	orig := task.DeepCopy()
	task.Spec.Suspend = false
	if task.Status.Phase.IsTerminal() && task.Status.Phase != trainingv1alpha1.PhaseStopped {
		task.Spec.ResumeToken = token
	}
	if err := c.Patch(ctx, &task, client.MergeFrom(orig)); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "traintask.training.scclabs.dev/%s continued\n", name)
	return nil
}

func cmdRerun(ctx context.Context, c client.Client, namespace, name string, out io.Writer) error {
	var task trainingv1alpha1.TrainTask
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
	_, _ = fmt.Fprintf(out, "traintask.training.scclabs.dev/%s rerun scheduled (runID=%d)\n", name, task.Spec.RunID)
	return nil
}

func cmdReleaseDebug(ctx context.Context, c client.Client, namespace, name string, out io.Writer) error {
	var task trainingv1alpha1.TrainTask
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &task); err != nil {
		return err
	}
	orig := task.DeepCopy()
	if task.Spec.Debug == nil {
		task.Spec.Debug = &trainingv1alpha1.DebugSpec{}
	}
	task.Spec.Debug.Release = true
	if err := c.Patch(ctx, &task, client.MergeFrom(orig)); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "traintask.training.scclabs.dev/%s debug hold released\n", name)
	return nil
}

func cmdExcludeNode(ctx context.Context, c client.Client, namespace, name, nodeName string, out io.Writer) error {
	var task trainingv1alpha1.TrainTask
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
	_, _ = fmt.Fprintf(out, "traintask.training.scclabs.dev/%s excluded node %s\n", name, nodeName)
	return nil
}

func cmdReportWorker(
	ctx context.Context, c client.Client, namespace, name, role string, workerIndex int, out io.Writer,
) error {
	var task trainingv1alpha1.TrainTask
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &task); err != nil {
		return err
	}
	var nodeName string
	for _, w := range task.Status.Workers {
		if role != "" && w.Role != role {
			continue
		}
		if int(w.WorkerIndex) == workerIndex && w.Node != "" {
			nodeName = w.Node
			break
		}
	}
	if nodeName == "" {
		return fmt.Errorf(
			"worker role=%q index=%d has no scheduled node on TrainTask %s/%s",
			role, workerIndex, namespace, name,
		)
	}
	return cmdExcludeNode(ctx, c, namespace, name, nodeName, out)
}

func cmdLogs(
	ctx context.Context, c client.Client, kc kubernetes.Interface,
	namespace, name, role string, rank int, follow bool, tailLines int64, out io.Writer,
) error {
	var task trainingv1alpha1.TrainTask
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
		if task.Status.RunID > 0 {
			match[render.RunIDLabel] = strconv.Itoa(int(task.Status.RunID))
		}
		if task.Status.Round > 0 {
			match[render.RoundLabel] = strconv.Itoa(int(task.Status.Round))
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

// cmdFromPod converts any standard Kubernetes Pod into a TrainTask manifest
// without coupling to any third-party workspace or devbox CRD.
func cmdFromPod(
	ctx context.Context,
	c client.Client,
	namespace, podName, taskName, commandStr string,
	workers int32,
	out io.Writer,
) error {
	var pod corev1.Pod
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: podName}, &pod); err != nil {
		return fmt.Errorf("read Pod %s/%s: %w", namespace, podName, err)
	}
	if len(pod.Spec.Containers) == 0 {
		return fmt.Errorf("pod %s/%s has no containers", namespace, podName)
	}
	main := pod.Spec.Containers[0]
	pvcByVol := make(map[string]string, len(pod.Spec.Volumes))
	for _, v := range pod.Spec.Volumes {
		if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName != "" {
			pvcByVol[v.Name] = v.PersistentVolumeClaim.ClaimName
		}
	}
	var storage []trainingv1alpha1.StorageMount
	for _, vm := range main.VolumeMounts {
		if claim, ok := pvcByVol[vm.Name]; ok && vm.MountPath != "" {
			storage = append(storage, trainingv1alpha1.StorageMount{
				ClaimName: claim,
				MountPath: vm.MountPath,
				ReadOnly:  vm.ReadOnly,
				SubPath:   vm.SubPath,
			})
		}
	}
	queueName := pod.Labels[render.QueueNameLabel]
	res := extractPodResources(main.Resources)
	return writeGeneratedTask(
		"Pod "+podName, namespace, podName, taskName, main.Image, commandStr,
		main.WorkingDir, queueName, workers, res, storage, out,
	)
}

func extractPodResources(req corev1.ResourceRequirements) trainingv1alpha1.WorkerResources {
	var out trainingv1alpha1.WorkerResources
	pick := func(name corev1.ResourceName) (string, int64, bool) {
		if q, ok := req.Limits[name]; ok && !q.IsZero() {
			return q.String(), q.Value(), true
		}
		if q, ok := req.Requests[name]; ok && !q.IsZero() {
			return q.String(), q.Value(), true
		}
		return "", 0, false
	}
	if s, _, ok := pick(corev1.ResourceCPU); ok {
		out.CPU = s
	}
	if s, _, ok := pick(corev1.ResourceMemory); ok {
		out.Memory = s
	}
	if _, v, ok := pick(corev1.ResourceName("nvidia.com/gpu")); ok && v > 0 {
		out.GPUsPerWorker = int32(v)
	}
	return out
}

func writeGeneratedTask(
	sourceDesc, namespace, srcName, taskName, image, commandStr, workingDir, queueName string,
	workers int32,
	res trainingv1alpha1.WorkerResources,
	storage []trainingv1alpha1.StorageMount,
	out io.Writer,
) error {
	if taskName == "" {
		taskName = naming.QualifiedName(srcName, "train")
	}
	var labels map[string]string
	if queueName != "" {
		labels = map[string]string{render.QueueNameLabel: queueName}
	}
	task := &trainingv1alpha1.TrainTask{
		APIVersion: trainingv1alpha1.GroupVersion.String(),
		Kind:       "TrainTask",
		Name:       taskName,
		Namespace:  namespace,
		Labels:     labels,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Description:   "Generated from " + sourceDesc,
			Image:         image,
			Command:       []string{commandStr},
			Workers:       workers,
			Resources:     res,
			WorkingDir:    workingDir,
			SharedStorage: storage,
			FaultTolerance: trainingv1alpha1.FaultTolerance{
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
		"kubectl-training — Manage TrainTask workloads declaratively",
		"",
		"Usage:",
		"  kubectl training list [-n namespace | -A]",
		"  kubectl training stop <name> [-n namespace]",
		"  kubectl training continue <name> [-n namespace]",
		"  kubectl training rerun <name> [-n namespace]",
		"  kubectl training release-debug <name> [-n namespace]",
		"  kubectl training exclude-node <name> <node-name> [-n namespace]",
		"  kubectl training report-worker <name> <worker-index> [--role name] [-n namespace]",
		"  kubectl training logs <name> [--role name] [--rank 0] [-f] [--tail 200] [-n namespace]",
		"  kubectl training from-pod <pod> [--name task] [--command '...'] [--workers 1] [-n namespace]",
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
