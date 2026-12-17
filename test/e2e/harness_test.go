//go:build e2e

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

// Package e2e runs full-stack end-to-end tests against a real kube-apiserver
// and etcd (envtest), executing the real compiled manager and kubectl-training
// binaries with real TLS admission webhooks, Prometheus scraping, and fault injection.
package e2e

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/adapters/modelhub"
	"github.com/scclabs/training/internal/adapters/nodehealth"
	"github.com/scclabs/training/internal/adapters/workspace"
	"github.com/scclabs/training/internal/render"
)

const (
	e2eDefaultTimeout  = 25 * time.Second
	e2ePollInterval    = 50 * time.Millisecond
	e2eNode0           = "e2e-gpu-node-0"
	e2eNode1           = "e2e-gpu-node-1"
	e2eNode2           = "e2e-gpu-node-2"
	e2eModelSharedNS   = "e2e-model-shared"
	e2eDefaultQueue    = "e2e-default-q"
	e2eTestImage       = "registry.local/train:v1"
	e2eTestCmd         = "python train.py"
	e2eGPUModel        = "NVIDIA-H100-80GB"
	e2eRoleHead        = "head"
	e2eRoleWorker      = "worker"
	e2eEnvtestCtx      = "envtest"
	e2eKeyNamespace    = "namespace"
	e2eKeyPhase        = "phase"
	e2eValTrue         = "true"
	e2ePortHTTP        = "http"
	e2eMem8Gi          = "8Gi"
	e2eMem16Gi         = "16Gi"
	e2eEnvLeaderAddr   = "LEADER_ADDR"
	e2eEnvTotalWorkers = "TOTAL_WORKERS"
	e2eKeyCPU          = "cpu"
	e2eKeyMemory       = "memory"
	e2eKeyGPU          = "gpu"
	e2eKeyGPUModel     = "gpuModel"
	e2eRDMAResource    = "rdma/hca"
)

var (
	e2eRestCfg    *rest.Config
	e2eClient     client.Client
	e2eScheme     *runtime.Scheme
	e2eKubeconfig string
	e2eManagerBin string
	e2eCLIBin     string
	e2eNSSeq      atomic.Int64
)

func TestMain(m *testing.M) {
	code, err := runE2EMain(m)
	if err != nil {
		fmt.Fprintf(os.Stderr, "e2e setup failed: %v\n", err)
		os.Exit(1)
	}
	os.Exit(code)
}

func runE2EMain(m *testing.M) (int, error) {
	ctrl.SetLogger(zap.New(zap.WriteTo(io.Discard)))
	tmpDir, err := os.MkdirTemp("", "training-e2e-*")
	if err != nil {
		return 1, fmt.Errorf("create temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	e2eManagerBin = filepath.Join(tmpDir, "manager")
	e2eCLIBin = filepath.Join(tmpDir, "kubectl-training")
	if err := buildBinary("../../cmd", e2eManagerBin); err != nil {
		return 1, fmt.Errorf("build manager binary: %w", err)
	}
	if err := buildBinary("../../cmd/kubectl-training", e2eCLIBin); err != nil {
		return 1, fmt.Errorf("build kubectl-training binary: %w", err)
	}

	crdPaths, err := collectCRDPaths()
	if err != nil {
		return 1, err
	}

	env := &envtest.Environment{
		CRDDirectoryPaths:     crdPaths,
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	if err != nil {
		return 1, fmt.Errorf("start envtest: %w", err)
	}
	defer func() { _ = env.Stop() }()

	e2eRestCfg = cfg
	e2eScheme = buildScheme()
	e2eClient, err = client.New(cfg, client.Options{Scheme: e2eScheme})
	if err != nil {
		return 1, fmt.Errorf("create e2e client: %w", err)
	}

	e2eKubeconfig = filepath.Join(tmpDir, "kubeconfig")
	if err := writeKubeconfig(cfg, e2eKubeconfig); err != nil {
		return 1, fmt.Errorf("write kubeconfig: %w", err)
	}

	if err := seedClusterBase(); err != nil {
		return 1, fmt.Errorf("seed cluster base: %w", err)
	}

	return m.Run(), nil
}

func buildBinary(pkgPath, outPath string) error {
	cmd := exec.Command("go", "build", "-o", outPath, pkgPath)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("go build %s: %w\n%s", pkgPath, err, out)
	}
	return nil
}

func collectCRDPaths() ([]string, error) {
	trainerDir, err := goModuleDir("github.com/kubeflow/trainer/v2")
	if err != nil {
		return nil, err
	}
	jobSetDir, err := goModuleDir("sigs.k8s.io/jobset")
	if err != nil {
		return nil, err
	}
	return []string{
		filepath.Join("..", "..", "config", "crd", "bases"),
		filepath.Join("..", "contract", "testdata"),
		filepath.Join("testdata"),
		filepath.Join(trainerDir, "manifests", "base", "crds", "trainer.kubeflow.org_trainingruntimes.yaml"),
		filepath.Join(trainerDir, "manifests", "base", "crds", "trainer.kubeflow.org_trainjobs.yaml"),
		filepath.Join(jobSetDir, "config", "components", "crd", "bases", "jobset.x-k8s.io_jobsets.yaml"),
	}, nil
}

func goModuleDir(mod string) (string, error) {
	out, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", mod).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("locate module %s: %w (%s)", mod, err, out)
	}
	return strings.TrimSpace(string(out)), nil
}

func buildScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(trainingv1alpha1.AddToScheme(s))
	utilruntime.Must(trainerv1alpha1.AddToScheme(s))
	utilruntime.Must(jobsetv1alpha2.AddToScheme(s))
	s.AddKnownTypeWithName(workspace.InstanceTypeGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(
		workspace.InstanceTypeGVK.GroupVersion().WithKind("InstanceTypeList"),
		&unstructured.UnstructuredList{},
	)
	s.AddKnownTypeWithName(modelhub.ModelCacheGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(
		modelhub.ModelCacheGVK.GroupVersion().WithKind("ModelCacheList"),
		&unstructured.UnstructuredList{},
	)
	s.AddKnownTypeWithName(nodehealth.NodeReportGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(
		nodehealth.NodeReportGVK.GroupVersion().WithKind("NodeReportList"),
		&unstructured.UnstructuredList{},
	)
	return s
}

func writeKubeconfig(cfg *rest.Config, path string) error {
	kubeCfg := clientcmdapi.Config{
		Clusters: map[string]*clientcmdapi.Cluster{
			e2eEnvtestCtx: {
				Server:                   cfg.Host,
				CertificateAuthorityData: cfg.CAData,
			},
		},
		AuthInfos: map[string]*clientcmdapi.AuthInfo{
			"admin": {
				ClientCertificateData: cfg.CertData,
				ClientKeyData:         cfg.KeyData,
				Token:                 cfg.BearerToken,
			},
		},
		Contexts: map[string]*clientcmdapi.Context{
			e2eEnvtestCtx: {
				Cluster:  e2eEnvtestCtx,
				AuthInfo: "admin",
			},
		},
		CurrentContext: e2eEnvtestCtx,
	}
	return clientcmd.WriteToFile(kubeCfg, path)
}

func seedClusterBase() error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	ns := &corev1.Namespace{Name: e2eModelSharedNS}
	if err := e2eClient.Create(ctx, ns); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	for _, name := range []string{e2eNode0, e2eNode1, e2eNode2} {
		n := &corev1.Node{
			Name: name,
			Labels: map[string]string{
				render.HostnameLabel: name,
				render.GPULabel:      e2eGPUModel,
			},
		}
		if err := e2eClient.Create(ctx, n); err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
		var live corev1.Node
		if err := e2eClient.Get(ctx, types.NamespacedName{Name: name}, &live); err != nil {
			return err
		}
		live.Status.Allocatable = corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("64"),
			corev1.ResourceMemory: resource.MustParse("512Gi"),
			render.GPUKey:         resource.MustParse("8"),
		}
		live.Status.Conditions = []corev1.NodeCondition{{
			Type:   corev1.NodeReady,
			Status: corev1.ConditionTrue,
		}}
		if err := e2eClient.Status().Update(ctx, &live); err != nil {
			return err
		}
	}
	return nil
}

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func newTestNamespace(t *testing.T, prefix string) string {
	t.Helper()
	id := e2eNSSeq.Add(1)
	name := fmt.Sprintf("e2e-%s-%d", prefix, id)
	ns := &corev1.Namespace{
		Name:   name,
		Labels: map[string]string{"kubernetes.io/metadata.name": name},
	}
	if err := e2eClient.Create(testCtx(t), ns); err != nil {
		t.Fatalf("create namespace %s: %v", name, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = e2eClient.Delete(ctx, ns)
	})
	return name
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func generateWebhookCerts(t *testing.T, certDir string) []byte {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ca key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "training-e2e-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create ca cert: %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate server key: %v", err)
	}
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caTmpl, &srvKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create server cert: %v", err)
	}
	srvCertPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER})
	srvKeyDER, err := x509.MarshalECPrivateKey(srvKey)
	if err != nil {
		t.Fatalf("marshal server key: %v", err)
	}
	srvKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: srvKeyDER})

	if err := os.WriteFile(filepath.Join(certDir, "tls.crt"), srvCertPEM, 0o600); err != nil {
		t.Fatalf("write tls.crt: %v", err)
	}
	if err := os.WriteFile(filepath.Join(certDir, "tls.key"), srvKeyPEM, 0o600); err != nil {
		t.Fatalf("write tls.key: %v", err)
	}
	return caPEM
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type managerOpts struct {
	watchNamespaces           []string
	configFile                string
	enableWebhook             bool
	webhookNamespace          string
	enableLeaderElection      bool
	leaderElectionNamespace   string
	defaultQueueName          string
	enforceDefaultQueue       bool
	executionBackend          string
	enableNetworkPolicy       bool
	exposedPortIngressNS      []string
	enableWorkspace           bool
	enableModelHub            bool
	allowedModelNamespaces    []string
	enableNodeReporting       bool
	prometheusURL             string
	prometheusTokenFile       string
	enablePerTaskMetrics      bool
	defaultTTLSeconds         *int
	deleteFinishedAfterSecs   *int
	allowCustomSA             bool
	allowHostNetwork          *bool
	allowRDMAIPCLock          *bool
	allowPreflightInitDevices *bool
	compactWorkerStatus       bool
	datasetCSIDriver          string
	spotPriorityClass         string
	guaranteedPriorityClass   string
	passthroughLabelPrefixes  []string
	unhealthyNodeConditions   []string
	unhealthyNodeTaints       []string
	shardCount                int
	shardID                   int
	extraArgs                 []string
}

type managerProcess struct {
	cmd         *exec.Cmd
	probeAddr   string
	metricsAddr string
	webhookPort int
	webhookName string
	logs        *syncBuffer
	done        chan error
	stopped     atomic.Bool
}

func buildManagerArgs(opts managerOpts, probeAddr, metricsAddr string) []string {
	args := []string{
		"--health-probe-bind-address=" + probeAddr,
		"--metrics-bind-address=" + metricsAddr,
		"--metrics-secure=false",
		fmt.Sprintf("--leader-elect=%t", opts.enableLeaderElection),
	}
	for _, pair := range []struct{ flag, val string }{
		{"--config", opts.configFile},
		{"--watch-namespaces", strings.Join(opts.watchNamespaces, ",")},
		{"--default-queue-name", opts.defaultQueueName},
		{"--execution-backend", opts.executionBackend},
		{"--exposed-port-ingress-namespaces", strings.Join(opts.exposedPortIngressNS, ",")},
		{"--allowed-model-namespaces", strings.Join(opts.allowedModelNamespaces, ",")},
		{"--prometheus-url", opts.prometheusURL},
		{"--prometheus-bearer-token-file", opts.prometheusTokenFile},
		{"--dataset-csi-driver", opts.datasetCSIDriver},
		{"--spot-priority-class", opts.spotPriorityClass},
		{"--guaranteed-priority-class", opts.guaranteedPriorityClass},
		{"--passthrough-label-prefixes", strings.Join(opts.passthroughLabelPrefixes, ",")},
		{"--unhealthy-node-conditions", strings.Join(opts.unhealthyNodeConditions, ",")},
		{"--unhealthy-node-taints", strings.Join(opts.unhealthyNodeTaints, ",")},
	} {
		if pair.val != "" {
			args = append(args, pair.flag+"="+pair.val)
		}
	}
	for _, pair := range []struct {
		flag string
		on   bool
	}{
		{"--enforce-default-queue", opts.enforceDefaultQueue},
		{"--enable-task-network-policy", opts.enableNetworkPolicy},
		{"--enable-workspace-integration", opts.enableWorkspace},
		{"--enable-modelhub-integration", opts.enableModelHub},
		{"--enable-node-reporting", opts.enableNodeReporting},
		{"--enable-per-task-metrics", opts.enablePerTaskMetrics},
		{"--allow-custom-service-account", opts.allowCustomSA},
		{"--compact-worker-status", opts.compactWorkerStatus},
	} {
		if pair.on {
			args = append(args, pair.flag+"=true")
		}
	}
	for _, pair := range []struct {
		flag string
		val  *bool
	}{
		{"--allow-host-network", opts.allowHostNetwork},
		{"--allow-rdma-ipc-lock", opts.allowRDMAIPCLock},
		{"--allow-preflight-init-devices", opts.allowPreflightInitDevices},
	} {
		if pair.val != nil {
			args = append(args, fmt.Sprintf("%s=%t", pair.flag, *pair.val))
		}
	}
	if opts.defaultTTLSeconds != nil {
		args = append(args, "--default-ttl-seconds-after-finished="+strconv.Itoa(*opts.defaultTTLSeconds))
	}
	if opts.deleteFinishedAfterSecs != nil {
		args = append(args, "--delete-finished-tasks-after-seconds="+strconv.Itoa(*opts.deleteFinishedAfterSecs))
	}
	if opts.shardCount > 1 {
		args = append(args,
			"--shard-count="+strconv.Itoa(opts.shardCount),
			"--shard-id="+strconv.Itoa(opts.shardID),
		)
	}
	return args
}

func startManager(t *testing.T, opts managerOpts) *managerProcess {
	t.Helper()
	probePort := freeTCPPort(t)
	metricsPort := freeTCPPort(t)
	probeAddr := fmt.Sprintf("127.0.0.1:%d", probePort)
	metricsAddr := fmt.Sprintf("127.0.0.1:%d", metricsPort)

	args := buildManagerArgs(opts, probeAddr, metricsAddr)

	var webhookPort int
	var caPEM []byte
	if opts.enableWebhook {
		webhookPort = freeTCPPort(t)
		certDir := t.TempDir()
		caPEM = generateWebhookCerts(t, certDir)
		args = append(args,
			"--enable-webhook=true",
			"--webhook-port="+strconv.Itoa(webhookPort),
			"--webhook-cert-path="+certDir,
		)
	} else {
		args = append(args, "--enable-webhook=false", "--webhook-port=-1")
	}
	args = append(args, opts.extraArgs...)

	cmd := exec.Command(e2eManagerBin, args...)
	cmd.Env = append(os.Environ(), "KUBECONFIG="+e2eKubeconfig)
	if opts.leaderElectionNamespace != "" {
		cmd.Env = append(cmd.Env, "POD_NAMESPACE="+opts.leaderElectionNamespace)
	}
	logs := &syncBuffer{}
	cmd.Stdout = logs
	cmd.Stderr = logs

	if err := cmd.Start(); err != nil {
		t.Fatalf("start manager: %v", err)
	}
	proc := &managerProcess{
		cmd:         cmd,
		probeAddr:   probeAddr,
		metricsAddr: metricsAddr,
		webhookPort: webhookPort,
		logs:        logs,
		done:        make(chan error, 1),
	}
	go func() {
		proc.done <- cmd.Wait()
	}()

	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("=== manager logs (%s) ===\n%s", probeAddr, proc.logs.String())
		}
		proc.cleanupWebhook()
		if !proc.stopped.Load() {
			_ = proc.stopWithSignal(syscall.SIGTERM, 5*time.Second)
		}
	})

	waitForHTTP200(t, "http://"+probeAddr+"/readyz", 20*time.Second, proc)
	if opts.enableWebhook {
		waitForTLSReady(t, fmt.Sprintf("127.0.0.1:%d", webhookPort), 10*time.Second)
		proc.webhookName = registerValidatingWebhook(t, opts.webhookNamespace, webhookPort, caPEM)
	}
	return proc
}

func (p *managerProcess) cleanupWebhook() {
	if p.webhookName == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = e2eClient.Delete(ctx, &admissionregistrationv1.ValidatingWebhookConfiguration{
		Name: p.webhookName,
	})
	p.webhookName = ""
}

func (p *managerProcess) stopWithSignal(sig syscall.Signal, timeout time.Duration) error {
	if !p.stopped.CompareAndSwap(false, true) {
		return nil
	}
	if p.cmd.Process != nil {
		_ = p.cmd.Process.Signal(sig)
	}
	select {
	case err := <-p.done:
		return err
	case <-time.After(timeout):
		if p.cmd.Process != nil {
			_ = p.cmd.Process.Kill()
		}
		return <-p.done
	}
}

func (p *managerProcess) stopGraceful(t *testing.T) {
	t.Helper()
	p.cleanupWebhook()
	if err := p.stopWithSignal(syscall.SIGTERM, 10*time.Second); err != nil {
		if _, ok := errors.AsType[*exec.ExitError](err); !ok {
			t.Fatalf("graceful stop manager: %v", err)
		}
	}
}

func (p *managerProcess) killHard(t *testing.T) {
	t.Helper()
	p.cleanupWebhook()
	_ = p.stopWithSignal(syscall.SIGKILL, 5*time.Second)
}

func (p *managerProcess) scrapeMetrics(t *testing.T) string {
	t.Helper()
	resp, err := http.Get("http://" + p.metricsAddr + "/metrics")
	if err != nil {
		t.Fatalf("scrape metrics: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("scrape metrics HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read metrics body: %v", err)
	}
	return string(body)
}

func registerValidatingWebhook(t *testing.T, targetNS string, port int, caPEM []byte) string {
	t.Helper()
	name := fmt.Sprintf("training-e2e-webhook-%d", e2eNSSeq.Add(1))
	urlStr := fmt.Sprintf("https://127.0.0.1:%d/validate-training-scclabs-dev-v1alpha1-traintask", port)
	failPolicy := admissionregistrationv1.Fail
	sideEffects := admissionregistrationv1.SideEffectClassNone
	scope := admissionregistrationv1.NamespacedScope
	timeout := int32(10)

	cfg := &admissionregistrationv1.ValidatingWebhookConfiguration{
		Name: name,
		Webhooks: []admissionregistrationv1.ValidatingWebhook{{
			Name:                    "vtraintask.training.scclabs.dev",
			AdmissionReviewVersions: []string{"v1"},
			SideEffects:             &sideEffects,
			FailurePolicy:           &failPolicy,
			TimeoutSeconds:          &timeout,
			NamespaceSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"kubernetes.io/metadata.name": targetNS},
			},
			ClientConfig: admissionregistrationv1.WebhookClientConfig{
				URL:      &urlStr,
				CABundle: caPEM,
			},
			Rules: []admissionregistrationv1.RuleWithOperations{{
				Operations: []admissionregistrationv1.OperationType{
					admissionregistrationv1.Create,
					admissionregistrationv1.Update,
				},
				APIGroups:   []string{trainingv1alpha1.GroupVersion.Group},
				APIVersions: []string{trainingv1alpha1.GroupVersion.Version},
				Resources:   []string{"traintasks"},
				Scope:       &scope,
			}},
		}},
	}
	if err := e2eClient.Create(testCtx(t), cfg); err != nil {
		t.Fatalf("register ValidatingWebhookConfiguration: %v", err)
	}
	return name
}

func waitForHTTP200(t *testing.T, urlStr string, timeout time.Duration, proc *managerProcess) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	hc := &http.Client{Timeout: time.Second}
	for time.Now().Before(deadline) {
		select {
		case err := <-proc.done:
			proc.stopped.Store(true)
			t.Fatalf("manager exited prematurely (%v):\n%s", err, proc.logs.String())
		default:
		}
		resp, err := hc.Get(urlStr)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(e2ePollInterval)
	}
	t.Fatalf("timed out waiting for %s:\n%s", urlStr, proc.logs.String())
}

func waitForTLSReady(t *testing.T, addr string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 500 * time.Millisecond}, "tcp", addr, &tls.Config{
			InsecureSkipVerify: true, //nolint:gosec // local self-signed webhook readiness probe
		})
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(e2ePollInterval)
	}
	t.Fatalf("timed out waiting for TLS webhook listener on %s", addr)
}

func waitFor(t *testing.T, desc string, cond func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(e2eDefaultTimeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ok, err := cond()
		if ok && err == nil {
			return
		}
		lastErr = err
		time.Sleep(e2ePollInterval)
	}
	t.Fatalf("timed out after %s waiting for %s (lastErr=%v)", e2eDefaultTimeout, desc, lastErr)
}

func runCLI(t *testing.T, args ...string) (string, error) {
	t.Helper()
	if len(args) == 0 {
		t.Fatal("runCLI requires a subcommand")
	}
	fullArgs := make([]string, 0, len(args)+1)
	fullArgs = append(fullArgs, args[0], "--kubeconfig="+e2eKubeconfig)
	fullArgs = append(fullArgs, args[1:]...)
	cmd := exec.Command(e2eCLIBin, fullArgs...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// --- Cluster simulation helpers ---

func getTask(t *testing.T, ns, name string) *trainingv1alpha1.TrainTask {
	t.Helper()
	var tk trainingv1alpha1.TrainTask
	if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: name}, &tk); err != nil {
		t.Fatalf("get TrainTask %s/%s: %v", ns, name, err)
	}
	return &tk
}

func waitTaskPhase(t *testing.T, ns, name string, want trainingv1alpha1.TrainTaskPhase) *trainingv1alpha1.TrainTask {
	t.Helper()
	var got trainingv1alpha1.TrainTask
	waitFor(t, fmt.Sprintf("TrainTask %s/%s phase=%s", ns, name, want), func() (bool, error) {
		if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: name}, &got); err != nil {
			return false, err
		}
		if got.Status.Phase != want {
			return false, fmt.Errorf("phase=%s reason=%s msg=%s", got.Status.Phase, got.Status.Reason, got.Status.Message)
		}
		return true, nil
	})
	return &got
}

func waitTrainJob(t *testing.T, ns, name string) *trainerv1alpha1.TrainJob {
	t.Helper()
	var tj trainerv1alpha1.TrainJob
	waitFor(t, fmt.Sprintf("TrainJob %s/%s", ns, name), func() (bool, error) {
		err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: name}, &tj)
		return err == nil, err
	})
	return &tj
}

func waitJobSet(t *testing.T, ns, name string) *jobsetv1alpha2.JobSet {
	t.Helper()
	var js jobsetv1alpha2.JobSet
	waitFor(t, fmt.Sprintf("JobSet %s/%s", ns, name), func() (bool, error) {
		err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: name}, &js)
		return err == nil, err
	})
	return &js
}

func waitTrainingRuntime(t *testing.T, ns, name string) *trainerv1alpha1.TrainingRuntime {
	t.Helper()
	var rt trainerv1alpha1.TrainingRuntime
	waitFor(t, fmt.Sprintf("TrainingRuntime %s/%s", ns, name), func() (bool, error) {
		err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: name}, &rt)
		return err == nil, err
	})
	return &rt
}

func createTestNode(t *testing.T, prefix string) string {
	t.Helper()
	name := fmt.Sprintf("e2e-node-%s-%d", prefix, e2eNSSeq.Add(1))
	n := &corev1.Node{
		Name: name,
		Labels: map[string]string{
			render.HostnameLabel: name,
			render.GPULabel:      e2eGPUModel,
		},
	}
	if err := e2eClient.Create(testCtx(t), n); err != nil {
		t.Fatalf("create test node %s: %v", name, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = e2eClient.Delete(ctx, &corev1.Node{Name: name})
	})
	var live corev1.Node
	if err := e2eClient.Get(testCtx(t), types.NamespacedName{Name: name}, &live); err != nil {
		t.Fatalf("get test node %s: %v", name, err)
	}
	live.Status.Allocatable = corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("64"),
		corev1.ResourceMemory: resource.MustParse("512Gi"),
		render.GPUKey:         resource.MustParse("8"),
	}
	live.Status.Conditions = []corev1.NodeCondition{{
		Type:   corev1.NodeReady,
		Status: corev1.ConditionTrue,
	}}
	if err := e2eClient.Status().Update(testCtx(t), &live); err != nil {
		t.Fatalf("update test node status %s: %v", name, err)
	}
	return name
}

func setNodeConditions(t *testing.T, nodeName string, conds []corev1.NodeCondition) {
	t.Helper()
	waitFor(t, fmt.Sprintf("update node %s conditions", nodeName), func() (bool, error) {
		var live corev1.Node
		if err := e2eClient.Get(testCtx(t), types.NamespacedName{Name: nodeName}, &live); err != nil {
			return false, err
		}
		orig := live.DeepCopy()
		live.Status.Conditions = conds
		if err := e2eClient.Status().Patch(testCtx(t), &live, client.MergeFrom(orig)); err != nil {
			return false, err
		}
		return true, nil
	})
}

func setNodeTaints(t *testing.T, nodeName string, taints []corev1.Taint) {
	t.Helper()
	waitFor(t, fmt.Sprintf("update node %s taints", nodeName), func() (bool, error) {
		var live corev1.Node
		if err := e2eClient.Get(testCtx(t), types.NamespacedName{Name: nodeName}, &live); err != nil {
			return false, err
		}
		orig := live.DeepCopy()
		live.Spec.Taints = taints
		if err := e2eClient.Patch(testCtx(t), &live, client.MergeFrom(orig)); err != nil {
			return false, err
		}
		return true, nil
	})
}

func setJobSetSuspend(t *testing.T, ns, name string, suspend bool) *jobsetv1alpha2.JobSet {
	t.Helper()
	var js jobsetv1alpha2.JobSet
	waitFor(t, fmt.Sprintf("patch JobSet %s/%s suspend=%v", ns, name, suspend), func() (bool, error) {
		if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: name}, &js); err != nil {
			return false, err
		}
		orig := js.DeepCopy()
		js.Spec.Suspend = new(suspend)
		if err := e2eClient.Patch(testCtx(t), &js, client.MergeFrom(orig)); err != nil {
			return false, err
		}
		return true, nil
	})
	return &js
}

func cleanupNodeReportsForTask(t *testing.T, taskName string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		var nr unstructured.UnstructuredList
		nr.SetGroupVersionKind(nodehealth.NodeReportGVK.GroupVersion().WithKind("NodeReportList"))
		if err := e2eClient.List(ctx, &nr, client.MatchingLabels{render.TaskLabel: taskName}); err == nil {
			for i := range nr.Items {
				_ = e2eClient.Delete(ctx, &nr.Items[i])
			}
		}
	})
}

func setTrainJobSuspend(t *testing.T, ns, name string, suspend bool) *trainerv1alpha1.TrainJob {
	t.Helper()
	var tj trainerv1alpha1.TrainJob
	waitFor(t, fmt.Sprintf("patch TrainJob %s/%s suspend=%v", ns, name, suspend), func() (bool, error) {
		if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: name}, &tj); err != nil {
			return false, err
		}
		orig := tj.DeepCopy()
		tj.Spec.Suspend = new(suspend)
		if err := e2eClient.Patch(testCtx(t), &tj, client.MergeFrom(orig)); err != nil {
			return false, err
		}
		return true, nil
	})
	return &tj
}

func completeTrainJob(t *testing.T, ns, name string, succeeded bool) {
	t.Helper()
	condType := trainerv1alpha1.TrainJobComplete
	reason := "Succeeded"
	if !succeeded {
		condType = trainerv1alpha1.TrainJobFailed
		reason = "Failed"
	}
	waitFor(t, fmt.Sprintf("complete TrainJob %s/%s", ns, name), func() (bool, error) {
		var tj trainerv1alpha1.TrainJob
		if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: name}, &tj); err != nil {
			return false, err
		}
		orig := tj.DeepCopy()
		tj.Status.Conditions = []metav1.Condition{{
			Type:               condType,
			Status:             metav1.ConditionTrue,
			Reason:             reason,
			Message:            reason,
			LastTransitionTime: metav1.Now(),
		}}
		if err := e2eClient.Status().Patch(testCtx(t), &tj, client.MergeFrom(orig)); err != nil {
			return false, err
		}
		return true, nil
	})
}

func completeJobSet(t *testing.T, ns, name string, succeeded bool) {
	t.Helper()
	condType := string(jobsetv1alpha2.JobSetCompleted)
	if !succeeded {
		condType = string(jobsetv1alpha2.JobSetFailed)
	}
	waitFor(t, fmt.Sprintf("complete JobSet %s/%s", ns, name), func() (bool, error) {
		var js jobsetv1alpha2.JobSet
		if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: ns, Name: name}, &js); err != nil {
			return false, err
		}
		orig := js.DeepCopy()
		js.Status.Conditions = []metav1.Condition{{
			Type:               condType,
			Status:             metav1.ConditionTrue,
			Reason:             condType,
			Message:            condType,
			LastTransitionTime: metav1.Now(),
		}}
		if err := e2eClient.Status().Patch(testCtx(t), &js, client.MergeFrom(orig)); err != nil {
			return false, err
		}
		return true, nil
	})
}

// ensureBackingJobSet mimics Kubeflow Trainer v2 creating a JobSet owned by TrainJob
// (with no managed-by label on JobSet.metadata so cache filtering regressions are caught).
func ensureBackingJobSet(t *testing.T, tj *trainerv1alpha1.TrainJob) *jobsetv1alpha2.JobSet {
	t.Helper()
	js := &jobsetv1alpha2.JobSet{
		Name:      tj.Name,
		Namespace: tj.Namespace,
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: trainerv1alpha1.GroupVersion.String(),
			Kind:       "TrainJob",
			Name:       tj.Name,
			UID:        tj.UID,
			Controller: new(true),
		}},
	}
	if err := e2eClient.Create(testCtx(t), js); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("create backing JobSet %s/%s: %v", tj.Namespace, tj.Name, err)
	}
	var out jobsetv1alpha2.JobSet
	if err := e2eClient.Get(testCtx(t), types.NamespacedName{Namespace: tj.Namespace, Name: tj.Name}, &out); err != nil {
		t.Fatalf("get backing JobSet %s/%s: %v", tj.Namespace, tj.Name, err)
	}
	return &out
}

type podSpecInput struct {
	ns         string
	taskName   string
	roundName  string
	runID      int32
	round      int32
	role       string
	index      int
	nodeName   string
	jobSetUID  types.UID
	debugHold  bool
	finalizers []string
	status     corev1.PodStatus
}

func upsertWorkerPod(t *testing.T, in podSpecInput) string {
	t.Helper()
	role := in.role
	if role == "" {
		role = render.DefaultRoleName
	}
	podName := fmt.Sprintf("%s-%s-0-%d", in.roundName, role, in.index)
	anns := map[string]string{
		"batch.kubernetes.io/job-completion-index": strconv.Itoa(in.index),
	}
	if in.debugHold {
		anns[render.DebugHoldAnnotation] = e2eValTrue
	}
	labels := map[string]string{
		render.TaskLabel:                 in.taskName,
		render.RunIDLabel:                strconv.Itoa(int(in.runID)),
		render.RoundLabel:                strconv.Itoa(int(in.round)),
		render.RoleLabel:                 role,
		render.ManagedByLabel:            render.ManagedByValue,
		"jobset.sigs.k8s.io/jobset-name": in.roundName,
	}
	if in.jobSetUID != "" {
		labels["jobset.sigs.k8s.io/jobset-uid"] = string(in.jobSetUID)
	}
	if role == render.DefaultRoleName {
		labels[render.TrainerNodeLabel] = render.TrainerNodeValue
	}

	var existing corev1.Pod
	key := types.NamespacedName{Namespace: in.ns, Name: podName}
	err := e2eClient.Get(testCtx(t), key, &existing)
	if apierrors.IsNotFound(err) {
		p := &corev1.Pod{
			Name:        podName,
			Namespace:   in.ns,
			Labels:      labels,
			Annotations: anns,
			Finalizers:  in.finalizers,
			Spec: corev1.PodSpec{
				NodeName: in.nodeName,
				Containers: []corev1.Container{{
					Name:  render.NodeContainerName,
					Image: e2eTestImage,
				}},
			},
		}
		if err := e2eClient.Create(testCtx(t), p); err != nil {
			t.Fatalf("create worker pod %s: %v", podName, err)
		}
		existing = *p
	} else if err != nil {
		t.Fatalf("get worker pod %s: %v", podName, err)
	}

	orig := existing.DeepCopy()
	existing.Status = in.status
	if err := e2eClient.Status().Patch(testCtx(t), &existing, client.MergeFrom(orig)); err != nil {
		t.Fatalf("patch worker pod status %s: %v", podName, err)
	}
	return podName
}

func runningReadyPodStatus(startTime time.Time) corev1.PodStatus {
	mt := metav1.NewTime(startTime)
	return corev1.PodStatus{
		Phase:     corev1.PodRunning,
		StartTime: &mt,
		Conditions: []corev1.PodCondition{{
			Type:   corev1.PodReady,
			Status: corev1.ConditionTrue,
		}},
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  render.NodeContainerName,
			Ready: true,
			State: corev1.ContainerState{
				Running: &corev1.ContainerStateRunning{StartedAt: mt},
			},
		}},
	}
}

func assertZeroTaskObjects(t *testing.T, desc, ns, taskName string, lists ...client.ObjectList) {
	t.Helper()
	waitFor(t, desc, func() (bool, error) {
		for _, list := range lists {
			if err := e2eClient.List(testCtx(t), list,
				client.InNamespace(ns), client.MatchingLabels{render.TaskLabel: taskName}); err != nil {
				return false, err
			}
			n, err := countListItems(list)
			if err != nil {
				return false, err
			}
			if n != 0 {
				return false, fmt.Errorf("remaining %T: %d", list, n)
			}
		}
		return true, nil
	})
}

func countListItems(list client.ObjectList) (int, error) {
	switch l := list.(type) {
	case *corev1.ServiceList:
		return len(l.Items), nil
	case *networkingv1.NetworkPolicyList:
		return len(l.Items), nil
	case *trainerv1alpha1.TrainJobList:
		return len(l.Items), nil
	case *trainerv1alpha1.TrainingRuntimeList:
		return len(l.Items), nil
	case *jobsetv1alpha2.JobSetList:
		return len(l.Items), nil
	case *corev1.PodList:
		return len(l.Items), nil
	default:
		return 0, fmt.Errorf("unsupported list type %T", list)
	}
}

func assertNoTaskNetworkResources(t *testing.T, ns, taskName string) {
	t.Helper()
	assertZeroTaskObjects(t, fmt.Sprintf("cleanup network resources for %s/%s", ns, taskName),
		ns, taskName, &corev1.ServiceList{}, &networkingv1.NetworkPolicyList{})
}

func assertNoTaskRoundWorkloads(t *testing.T, ns, taskName string) {
	t.Helper()
	assertZeroTaskObjects(t, fmt.Sprintf("cleanup round workloads for %s/%s", ns, taskName),
		ns, taskName, &trainerv1alpha1.TrainJobList{}, &trainerv1alpha1.TrainingRuntimeList{})
}

func assertNoTaskJobSets(t *testing.T, ns, taskName string) {
	t.Helper()
	assertZeroTaskObjects(t, fmt.Sprintf("cleanup JobSets for %s/%s", ns, taskName),
		ns, taskName, &jobsetv1alpha2.JobSetList{})
}

func makeInstanceType(name string, spec map[string]any) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": name},
		"spec":     spec,
	}}
	u.SetGroupVersionKind(workspace.InstanceTypeGVK)
	return u
}

func makeModelCache(ns, name, pvcName string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": name, e2eKeyNamespace: ns},
		"spec":     map[string]any{"sharedFilesystem": map[string]any{"pvcName": pvcName}},
	}}
	u.SetGroupVersionKind(modelhub.ModelCacheGVK)
	return u
}

// --- Mock Prometheus Server with fault injection ---

type promMode int32

const (
	promModeOK promMode = iota
	promModeTimeout
	promModeError500
	promModeRedirect
)

type mockPromServer struct {
	srv           *httptest.Server
	mode          atomic.Int32
	hits          atomic.Int64
	expectedToken atomic.Value
	mu            sync.RWMutex
	podUtils      map[string]float64   // "ns/pod" -> util % (direct namespace/pod)
	exportedUtils map[string][]float64 // "ns/pod" -> multi-GPU series (exported_namespace/exported_pod)
}

func newMockPromServer(t *testing.T, bearerToken string) *mockPromServer {
	t.Helper()
	m := &mockPromServer{
		podUtils:      map[string]float64{},
		exportedUtils: map[string][]float64{},
	}
	m.expectedToken.Store(bearerToken)
	m.srv = httptest.NewServer(http.HandlerFunc(m.handle))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *mockPromServer) URL() string { return m.srv.URL }

func (m *mockPromServer) SetMode(mode promMode) { m.mode.Store(int32(mode)) }

func (m *mockPromServer) SetPodUtil(ns, pod string, pct float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.podUtils[ns+"/"+pod] = pct
}

func (m *mockPromServer) SetExportedPodUtils(ns, pod string, utils []float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.exportedUtils[ns+"/"+pod] = append([]float64(nil), utils...)
}

func (m *mockPromServer) Hits() int64 { return m.hits.Load() }

func (m *mockPromServer) handle(w http.ResponseWriter, r *http.Request) {
	m.hits.Add(1)
	if tok, _ := m.expectedToken.Load().(string); tok != "" {
		if r.Header.Get("Authorization") != "Bearer "+tok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
	}
	switch promMode(m.mode.Load()) {
	case promModeTimeout:
		select {
		case <-time.After(4 * time.Second):
		case <-r.Context().Done():
		}
		return
	case promModeError500:
		w.WriteHeader(http.StatusInternalServerError)
		return
	case promModeRedirect:
		http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
		return
	}

	m.mu.RLock()
	results := make([]map[string]any, 0, len(m.podUtils)+len(m.exportedUtils))
	for k, v := range m.podUtils {
		ns, pod, _ := strings.Cut(k, "/")
		results = append(results, map[string]any{
			"metric": map[string]string{e2eKeyNamespace: ns, "pod": pod},
			"value":  []any{float64(time.Now().Unix()), fmt.Sprintf("%.1f", v)},
		})
	}
	for k, vals := range m.exportedUtils {
		ns, pod, _ := strings.Cut(k, "/")
		for gpuIdx, v := range vals {
			results = append(results, map[string]any{
				"metric": map[string]string{
					e2eKeyNamespace:      "gpu-operator",
					"pod":                fmt.Sprintf("dcgm-exporter-%d", gpuIdx),
					"exported_namespace": ns,
					"exported_pod":       pod,
				},
				"value": []any{float64(time.Now().Unix()), fmt.Sprintf("%.1f", v)},
			})
		}
	}
	m.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status": "success",
		"data": map[string]any{
			"resultType": "vector",
			"result":     results,
		},
	})
}

func extractMetricValue(metricsText, metricPrefix string) (float64, bool) {
	for line := range strings.SplitSeq(metricsText, "\n") {
		if strings.HasPrefix(line, "#") || !strings.HasPrefix(line, metricPrefix) {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		v, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err == nil {
			return v, true
		}
	}
	return 0, false
}
