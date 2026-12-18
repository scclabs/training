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
// resources via declarative spec operations.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/render"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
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
		return cmdReleaseDebug(ctx, c, ns, pos[0], strconv.FormatInt(time.Now().UnixNano(), 10), stdout)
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
		"NAMESPACE\tNAME\tPHASE\tQUEUE\tWORKERS\tGPUS\tRUN/ROUND\tRESTARTS\tPREEMPTS\tNODEFAILS\tRUNTIME",
	)
	for i := range list.Items {
		t := &list.Items[i]
		workers := t.Status.CurrentWorkers
		if workers <= 0 {
			workers = t.Spec.DesiredTotalWorkers()
		}
		queue := strings.TrimSpace(t.Labels[render.QueueNameLabel])
		if queue == "" {
			queue = "-"
		}
		gpus := displayTaskGPUs(t)
		sec := t.Status.LiveMeteredSeconds(now)
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\t%d\t%d/%d\t%d\t%d\t%d\t%ds\n",
			t.Namespace, t.Name, t.Status.Phase, queue, workers, gpus,
			t.Spec.RunID, t.Status.Round, t.Status.RestartCount, t.Status.PreemptionCount,
			t.Status.NodeFailureCount, sec)
	}
	return tw.Flush()
}

func displayTaskGPUs(t *trainingv1alpha1.TrainTask) int32 {
	if t.Status.ResolvedTotalGPUs > 0 {
		return t.Status.ResolvedTotalGPUs
	}
	if len(t.Status.Roles) > 0 {
		var total int32
		for i := range t.Status.Roles {
			total += t.Status.Roles[i].Replicas * t.Status.Roles[i].GPUs
		}
		return total
	}
	var total int32
	for i := range t.Spec.Roles {
		role := &t.Spec.Roles[i]
		merged := make(corev1.ResourceList, len(t.Spec.Resources)+len(role.Resources))
		maps.Copy(merged, t.Spec.Resources)
		maps.Copy(merged, role.Resources)
		total += max(role.Replicas, 1) * render.ExtractRoleGPUs(merged, render.Options{})
	}
	return total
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

func cmdReleaseDebug(ctx context.Context, c client.Client, namespace, name, token string, out io.Writer) error {
	var task trainingv1alpha1.TrainTask
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &task); err != nil {
		return err
	}
	orig := task.DeepCopy()
	if task.Spec.Debug == nil {
		task.Spec.Debug = &trainingv1alpha1.DebugSpec{}
	}
	task.Spec.Debug.ReleaseToken = token
	task.Spec.Debug.Release = false
	if err := c.Patch(ctx, &task, client.MergeFrom(orig)); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "traintask.training.scclabs.dev/%s debug hold released\n", name)
	return nil
}

func cmdExcludeNode(ctx context.Context, c client.Client, namespace, name, nodeName string, out io.Writer) error {
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var task trainingv1alpha1.TrainTask
		if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &task); err != nil {
			return err
		}
		if slices.Contains(task.Spec.ExcludedNodes, nodeName) {
			return nil
		}
		orig := task.DeepCopy()
		task.Spec.ExcludedNodes = append(task.Spec.ExcludedNodes, nodeName)
		return c.Patch(ctx, &task, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}))
	}); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "traintask.training.scclabs.dev/%s excluded node %s\n", name, nodeName)
	return nil
}

func podRankIndex(p *corev1.Pod) string {
	if idx := p.Labels[batchv1.JobCompletionIndexAnnotation]; idx != "" {
		return idx
	}
	return p.Annotations[batchv1.JobCompletionIndexAnnotation]
}

func isNewerPod(candidate, current *corev1.Pod) bool {
	if current == nil {
		return true
	}
	if !candidate.CreationTimestamp.Equal(&current.CreationTimestamp) {
		return candidate.CreationTimestamp.After(current.CreationTimestamp.Time)
	}
	if candidate.UID != current.UID {
		return candidate.UID > current.UID
	}
	return candidate.Name > current.Name
}

func findWorkerPod(
	ctx context.Context,
	c client.Client,
	task *trainingv1alpha1.TrainTask,
	role string,
	rank int,
) (*corev1.Pod, error) {
	if role == "" {
		role = render.EffectiveLeaderRole(task)
	}
	var pods corev1.PodList
	match := client.MatchingLabels{render.TaskLabel: task.Name}
	if role != "" {
		match[render.RoleLabel] = role
	}
	if task.Status.RunID > 0 {
		match[render.RunIDLabel] = strconv.Itoa(int(task.Status.RunID))
	}
	if task.Status.Round > 0 {
		match[render.RoundLabel] = strconv.Itoa(int(task.Status.Round))
	}
	if err := c.List(ctx, &pods, client.InNamespace(task.Namespace), match); err != nil {
		return nil, err
	}
	rankStr := strconv.Itoa(rank)
	var best *corev1.Pod
	for i := range pods.Items {
		p := &pods.Items[i]
		if podRankIndex(p) == rankStr && isNewerPod(p, best) {
			best = p
		}
	}
	if best != nil {
		return best, nil
	}
	if len(pods.Items) > 0 && rank == 0 {
		for i := range pods.Items {
			p := &pods.Items[i]
			if isNewerPod(p, best) {
				best = p
			}
		}
		return best, nil
	}
	return nil, nil
}

func cmdReportWorker(
	ctx context.Context, c client.Client, namespace, name, role string, workerIndex int, out io.Writer,
) error {
	var task trainingv1alpha1.TrainTask
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &task); err != nil {
		return err
	}
	pod, err := findWorkerPod(ctx, c, &task, role, workerIndex)
	if err != nil {
		return err
	}
	if pod == nil || pod.Spec.NodeName == "" {
		return fmt.Errorf(
			"worker role=%q index=%d has no scheduled node on TrainTask %s/%s",
			role, workerIndex, namespace, name,
		)
	}
	return cmdExcludeNode(ctx, c, namespace, name, pod.Spec.NodeName, out)
}

func cmdLogs(
	ctx context.Context, c client.Client, kc kubernetes.Interface,
	namespace, name, role string, rank int, follow bool, tailLines int64, out io.Writer,
) error {
	var task trainingv1alpha1.TrainTask
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &task); err != nil {
		return err
	}
	pod, err := findWorkerPod(ctx, c, &task, role, rank)
	if err != nil {
		return err
	}
	if pod == nil {
		return fmt.Errorf("no worker pod found for TrainTask %s/%s role=%q rank=%d", namespace, name, role, rank)
	}
	opts := &corev1.PodLogOptions{
		Container: render.NodeContainerName,
		Follow:    follow,
	}
	if tailLines > 0 {
		opts.TailLines = &tailLines
	}
	stream, err := kc.CoreV1().Pods(namespace).GetLogs(pod.Name, opts).Stream(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = stream.Close() }()
	_, err = io.Copy(out, stream)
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
