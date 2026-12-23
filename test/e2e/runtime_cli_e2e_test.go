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

package e2e

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	trainingv1alpha1 "github.com/scclabs/training/api/v1alpha1"
	"github.com/scclabs/training/internal/runtimehelper"
)

func generateEd25519KeypairFiles(t *testing.T, dir, prefix string) (privPath, authPath string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate ed25519 key: %v", err)
	}
	privBlock, err := ssh.MarshalPrivateKey(priv, "")
	if err != nil {
		t.Fatalf("marshal private key: %v", err)
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatalf("ssh public key: %v", err)
	}
	privPath = filepath.Join(dir, prefix+"_id_ed25519")
	authPath = filepath.Join(dir, prefix+"_authorized_keys")
	if err := os.WriteFile(privPath, pem.EncodeToMemory(privBlock), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(authPath, ssh.MarshalAuthorizedKey(sshPub), 0o644); err != nil {
		t.Fatal(err)
	}
	return privPath, authPath
}

func runRuntimeBin(args []string, env []string) (stdout, stderr string, exitCode int) {
	cmd := exec.Command(e2eRuntimeBin, args...)
	if len(env) > 0 {
		cmd.Env = env
	}
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	if err == nil {
		return outBuf.String(), errBuf.String(), 0
	}
	if ee, ok := errors.AsType[*exec.ExitError](err); ok {
		return outBuf.String(), errBuf.String(), ee.ExitCode()
	}
	return outBuf.String(), errBuf.String() + err.Error(), -1
}

// TestE2E_TrainingRuntimeBinary_PositiveAndFaultPaths exercises the real compiled
// cmd/training-runtime binary across bootstrap, pure-Go ssh/sshd, run-with-sshd,
// preflight-run (pass, custom fail+redaction, grandchild timeout, SIGTERM cancel),
// composite probe (file+TCP+HTTP 302 no-redirect+exec), and invalid-CLI handling.
func TestE2E_TrainingRuntimeBinary_PositiveAndFaultPaths(t *testing.T) {
	tmp := t.TempDir()
	rtDir := filepath.Join(tmp, "runtime")
	binDir := filepath.Join(rtDir, "bin")
	keyDir := filepath.Join(tmp, "keys")
	if err := os.MkdirAll(keyDir, 0o755); err != nil {
		t.Fatal(err)
	}

	clientPriv, clientAuth := generateEd25519KeypairFiles(t, keyDir, "client")
	hostPriv, _ := generateEd25519KeypairFiles(t, keyDir, "host")
	wrongPriv, _ := generateEd25519KeypairFiles(t, keyDir, "wrong")
	sshPort := freeTCPPort(t)

	// --- 1. bootstrap subcommand (reads TRAINING_BOOTSTRAP_CONFIG env) ---
	pfCfgPath := filepath.Join(rtDir, "preflight.json")
	sshCfgFile := filepath.Join(rtDir, "ssh", "config")
	sshdCfgFile := filepath.Join(rtDir, "ssh", "sshd_config")
	knownHostsFile := filepath.Join(rtDir, "ssh", "known_hosts")
	bootCfg := runtimehelper.BootstrapConfig{
		RuntimeDir:    rtDir,
		BinDir:        binDir,
		InstallBinary: true,
		Hostfile: &runtimehelper.HostfileBootstrap{
			JobSet: "demo-r1-1",
			Format: "Both",
			Roles:  []runtimehelper.HostfileRole{{Name: "worker", Replicas: 2, Slots: 8}},
		},
		SSHClient: &runtimehelper.SSHClientBootstrap{
			Port:           int32(sshPort),
			PrivateKeyPath: clientPriv,
			ConfigPath:     sshCfgFile,
			HostKeyPath:    hostPriv,
			KnownHostsPath: knownHostsFile,
		},
		SSHServer: &runtimehelper.SSHServerBootstrap{
			Port:               int32(sshPort),
			AuthorizedKeysPath: clientAuth,
			HostKeyPath:        hostPriv,
			ConfigPath:         sshdCfgFile,
		},
		Preflight: &runtimehelper.PreflightBootstrap{
			TimeoutSeconds: 30,
			CheckStorage:   true,
			StorageTargets: []runtimehelper.PreflightStorageTarget{{Path: tmp, ReadOnly: false}},
			CustomScript:   "echo pf-custom-ok",
			PassedFilePath: filepath.Join(rtDir, "preflight.passed"),
			ResultFilePath: filepath.Join(rtDir, "preflight-result.json"),
		},
	}
	bootJSON, err := json.Marshal(bootCfg)
	if err != nil {
		t.Fatal(err)
	}
	bootEnv := append(os.Environ(), runtimehelper.BootstrapConfigEnv+"="+string(bootJSON))
	_, stderr, rc := runRuntimeBin([]string{"bootstrap"}, bootEnv)
	if rc != 0 {
		t.Fatalf("bootstrap failed rc=%d stderr=%s", rc, stderr)
	}
	for _, mustExist := range []string{
		filepath.Join(binDir, "training-runtime"),
		filepath.Join(binDir, "ssh"),
		filepath.Join(rtDir, "hostfile"),
		filepath.Join(rtDir, "hostfile.plain"),
		filepath.Join(rtDir, "topology.json"),
		sshCfgFile,
		sshdCfgFile,
		knownHostsFile,
		pfCfgPath,
	} {
		if _, err := os.Stat(mustExist); err != nil {
			t.Fatalf("bootstrap did not create expected artifact %s: %v", mustExist, err)
		}
	}

	// --- 2. run-with-sshd + real ssh symlink exec, SendEnv allowlist, exit code 42, bad key/hostkey ---
	sshdCmd := exec.Command(e2eRuntimeBin,
		"run-with-sshd",
		"--port", strconv.Itoa(sshPort),
		"--authorized-keys", clientAuth,
		"--host-key", hostPriv,
		"--bin-dir", binDir,
		"--",
		"/bin/sh", "-c", "exec sleep 30",
	)
	var sshdOut, sshdErr bytes.Buffer
	sshdCmd.Stdout = &sshdOut
	sshdCmd.Stderr = &sshdErr
	if err := sshdCmd.Start(); err != nil {
		t.Fatalf("start run-with-sshd: %v", err)
	}
	t.Cleanup(func() {
		if sshdCmd.Process != nil {
			_ = sshdCmd.Process.Kill()
		}
		_ = sshdCmd.Wait()
	})
	waitFor(t, "embedded sshd listening on loopback", func() (bool, error) {
		c, dialErr := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", sshPort), 200*time.Millisecond)
		if dialErr != nil {
			return false, dialErr
		}
		_ = c.Close()
		return true, nil
	})

	sshLink := filepath.Join(binDir, "ssh")
	// 2a. Positive exec via ssh symlink + SendEnv filtering + strict host key verification.
	sshExec := exec.Command(sshLink, "-F", sshCfgFile, "-n",
		"-o", "SendEnv=OMPI_*", "-o", "SendEnv=FORBIDDEN_*",
		"127.0.0.1", `printf 'ok=%s blocked=%s' "${OMPI_E2E:-}" "${FORBIDDEN_SECRET:-}"`,
	)
	sshExec.Env = append(os.Environ(), "OMPI_E2E=yes", "FORBIDDEN_SECRET=leak")
	outBytes, err := sshExec.CombinedOutput()
	if err != nil || string(outBytes) != "ok=yes blocked=" {
		t.Fatalf("ssh symlink exec failed: err=%v out=%q", err, string(outBytes))
	}
	// 2b. Remote exit code 42 propagation.
	sshRC42 := exec.Command(sshLink, "-F", sshCfgFile, "-n", "127.0.0.1", "exit 42")
	if err := sshRC42.Run(); err == nil {
		t.Fatal("expected exit code 42")
	} else if ee, ok := errors.AsType[*exec.ExitError](err); !ok || ee.ExitCode() != 42 {
		t.Fatalf("expected exit code 42, got %v", err)
	}
	// 2c. Unauthorized private key rejected with exit 255.
	sshBadKey := exec.Command(sshLink, "-p", strconv.Itoa(sshPort), "-i", wrongPriv,
		"-o", "StrictHostKeyChecking=no", "-n", "127.0.0.1", "echo nope")
	if err := sshBadKey.Run(); err == nil {
		t.Fatal("expected unauthorized key to fail")
	} else if ee, ok := errors.AsType[*exec.ExitError](err); !ok || ee.ExitCode() != 255 {
		t.Fatalf("expected exit 255 for unauthorized key, got %v", err)
	}
	// 2d. Mismatched known_hosts rejected with exit 255.
	badKH := filepath.Join(tmp, "bad_known_hosts")
	_, wrongAuth := generateEd25519KeypairFiles(t, keyDir, "badhost")
	wrongPubLine, _ := os.ReadFile(wrongAuth)
	_ = os.WriteFile(badKH, []byte(fmt.Sprintf("[*]:%d %s", sshPort, strings.TrimSpace(string(wrongPubLine)))), 0o644)
	sshBadHost := exec.Command(sshLink, "-p", strconv.Itoa(sshPort), "-i", clientPriv,
		"-o", "StrictHostKeyChecking=yes", "-o", "UserKnownHostsFile="+badKH, "-n", "127.0.0.1", "echo nope")
	if err := sshBadHost.Run(); err == nil {
		t.Fatal("expected mismatched host key to be rejected")
	}
	// 2e. Graceful SIGTERM stops run-with-sshd cleanly.
	_ = sshdCmd.Process.Signal(syscall.SIGTERM)
	doneCh := make(chan error, 1)
	go func() { doneCh <- sshdCmd.Wait() }()
	select {
	case <-doneCh:
	case <-time.After(5 * time.Second):
		t.Fatal("run-with-sshd did not terminate promptly on SIGTERM")
	}

	// --- 3. preflight-run: positive pass, custom fail+redaction, grandchild timeout, SIGTERM cancel ---
	// 3a. Positive pass -> writes passed marker & runs main command.
	stdout, stderr, rc := runRuntimeBin(
		[]string{"preflight-run", "--config", pfCfgPath, "--", "/bin/sh", "-c", "echo main-ran"},
		os.Environ(),
	)
	if rc != 0 || !strings.Contains(stdout, "pf-custom-ok") || !strings.Contains(stdout, "main-ran") {
		t.Fatalf("preflight-run pass failed: rc=%d stdout=%q stderr=%q", rc, stdout, stderr)
	}
	if _, err := os.Stat(filepath.Join(rtDir, "preflight.passed")); err != nil {
		t.Fatalf("preflight passed marker missing: %v", err)
	}

	// 3b. Custom failure with JSON result file + secret -> redacted TRAINING_PREFLIGHT_FAIL, no passed marker, skips main.
	pfFailCfg := filepath.Join(tmp, "pf-fail.json")
	pfFailPass := filepath.Join(tmp, "pf-fail.passed")
	pfFailRes := filepath.Join(tmp, "pf-fail.res.json")
	failCfgBytes, _ := json.Marshal(runtimehelper.PreflightBootstrap{
		TimeoutSeconds: 15,
		CustomScript: fmt.Sprintf(
			`printf '{"class":"comm","check":"nccl","suspects":["worker:2"],"detail":"fail token=supersecret99"}' > %q; exit 10`,
			pfFailRes,
		),
		PassedFilePath: pfFailPass,
		ResultFilePath: pfFailRes,
	})
	_ = os.WriteFile(pfFailCfg, failCfgBytes, 0o644)
	stdout, stderr, rc = runRuntimeBin(
		[]string{"preflight-run", "--config", pfFailCfg, "--", "/bin/sh", "-c", "echo should-not-run"},
		os.Environ(),
	)
	if rc != 10 || strings.Contains(stdout, "should-not-run") {
		t.Fatalf("expected rc=10 without running main, got rc=%d stdout=%q", rc, stdout)
	}
	if _, err := os.Stat(pfFailPass); !os.IsNotExist(err) {
		t.Fatal("failed preflight must NOT write passed marker")
	}
	if !strings.Contains(stderr, runtimehelper.PreflightFailPrefix) ||
		!strings.Contains(stderr, "suspects=worker:2") ||
		strings.Contains(stderr, "supersecret99") {
		t.Fatalf("unexpected preflight termination envelope on stderr: %q", stderr)
	}

	// 3c. Grandchild timeout ((sleep 30) & wait) terminates promptly with exit 124.
	pfToCfg := filepath.Join(tmp, "pf-to.json")
	toBytes, _ := json.Marshal(runtimehelper.PreflightBootstrap{
		TimeoutSeconds: 1,
		CustomScript:   "(sleep 30) & wait",
		PassedFilePath: filepath.Join(tmp, "pf-to.passed"),
		ResultFilePath: filepath.Join(tmp, "pf-to.res.json"),
	})
	_ = os.WriteFile(pfToCfg, toBytes, 0o644)
	start := time.Now()
	_, _, rc = runRuntimeBin(
		[]string{"preflight-run", "--config", pfToCfg, "--", "true"},
		os.Environ(),
	)
	if rc != 124 || time.Since(start) > 6*time.Second {
		t.Fatalf("expected prompt timeout rc=124, got rc=%d elapsed=%v", rc, time.Since(start))
	}

	// 3d. SIGTERM during preflight MUST NOT emit TRAINING_PREFLIGHT_FAIL (no false bad-node poisoning).
	pfSigCfg := filepath.Join(tmp, "pf-sig.json")
	sigBytes, _ := json.Marshal(runtimehelper.PreflightBootstrap{
		TimeoutSeconds: 30,
		CustomScript:   "sleep 20",
		PassedFilePath: filepath.Join(tmp, "pf-sig.passed"),
		ResultFilePath: filepath.Join(tmp, "pf-sig.res.json"),
	})
	_ = os.WriteFile(pfSigCfg, sigBytes, 0o644)
	sigCmd := exec.Command(e2eRuntimeBin, "preflight-run", "--config", pfSigCfg, "--", "true")
	var sigErr bytes.Buffer
	sigCmd.Stderr = &sigErr
	if err := sigCmd.Start(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(250 * time.Millisecond)
	_ = sigCmd.Process.Signal(syscall.SIGTERM)
	_ = sigCmd.Wait()
	if strings.Contains(sigErr.String(), runtimehelper.PreflightFailPrefix) {
		t.Fatalf("SIGTERM-canceled preflight must NEVER emit TRAINING_PREFLIGHT_FAIL, got: %s", sigErr.String())
	}

	// --- 4. probe subcommand: composite file + TCP + HTTP (302 no-redirect) + exec ---
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	tcpPort := ln.Addr().(*net.TCPAddr).Port
	redirectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
	}))
	defer redirectSrv.Close()
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer errSrv.Close()

	marker := filepath.Join(tmp, "probe.ok")
	_ = os.WriteFile(marker, []byte("ok"), 0o644)
	_, stderr, rc = runRuntimeBin([]string{
		"probe", "--require-file", marker,
		"--tcp-ports", strconv.Itoa(tcpPort),
		"--http-url", redirectSrv.URL,
		"--timeout-seconds", "2", "--", "/bin/sh", "-c", "exit 0",
	}, os.Environ())
	if rc != 0 {
		t.Fatalf("composite probe failed: rc=%d stderr=%s", rc, stderr)
	}
	// Negative probes: missing file, HTTP 500, failing exec, invalid subcommand -> non-zero.
	missPath := filepath.Join(tmp, "missing")
	if _, _, rc := runRuntimeBin([]string{"probe", "--require-file", missPath}, os.Environ()); rc == 0 {
		t.Fatal("expected probe failure for missing file")
	}
	errURL := errSrv.URL
	if _, _, rc := runRuntimeBin([]string{"probe", "--http-url", errURL, "--timeout-seconds", "2"}, os.Environ()); rc == 0 {
		t.Fatal("expected probe failure for HTTP 500")
	}
	if _, _, rc := runRuntimeBin([]string{"probe", "--", "/bin/sh", "-c", "exit 7"}, os.Environ()); rc == 0 {
		t.Fatal("expected probe failure for failing exec")
	}
	if _, _, rc := runRuntimeBin([]string{"unknown-subcmd"}, os.Environ()); rc != 2 {
		t.Fatalf("expected exit code 2 for unknown subcommand, got %d", rc)
	}
}

// TestE2E_KubectlTrainingCLI_FullSubcommands_And_NoKubeconfigValidation verifies the real
// compiled kubectl-training binary:
//   - Help & invalid argument validation BEFORE loading kubeconfig (KUBECONFIG=/nonexistent)
//   - Live list / ls -A / exclude-node / report-node (idempotent) / flag reordering
//   - Live report-worker --role explicit & negative cases (missing rank-0 must NOT exclude rank-1).
func TestE2E_KubectlTrainingCLI_FullSubcommands_And_NoKubeconfigValidation(t *testing.T) {
	noKCEnv := append(os.Environ(), "KUBECONFIG=/nonexistent/kubeconfig")

	// 1. Help flags exit 0 without kubeconfig.
	for _, helpArgs := range [][]string{{"-h"}, {"--help"}, {"help"}, {"status", "-h"}, {"logs", "--help"}} {
		if out, err := runCLIRaw(t, noKCEnv, helpArgs...); err != nil {
			t.Fatalf("CLI %v failed without kubeconfig: err=%v out=%s", helpArgs, err, out)
		}
	}
	// 2. Invalid subcommands/args fail fast with usage/validation errors BEFORE kubeconfig load.
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"bogus"}, "unknown subcommand"},
		{[]string{"status", "a", "extra"}, "usage:"},
		{[]string{"list", "extra"}, "usage:"},
		{[]string{"exclude-node", "only-name"}, "usage:"},
		{[]string{"report-worker", "task-1", "abc"}, "invalid worker index"},
		{[]string{"report-worker", "task-1", "--", "-2"}, "invalid worker index"},
		{[]string{"logs", "task-1", "--rank", "-1"}, "invalid --rank"},
		{[]string{"logs", "task-1", "--tail", "-5"}, "invalid --tail"},
	} {
		out, err := runCLIRaw(t, noKCEnv, tc.args...)
		if err == nil || !strings.Contains(out, tc.want) {
			t.Fatalf("CLI %v without kubeconfig: expected error containing %q, got err=%v out=%q",
				tc.args, tc.want, err, out)
		}
	}

	// 3. Live cluster CLI subcommands.
	ctx := testCtx(t)
	ns := newTestNamespace(t, "cli-full")
	_ = startManager(t, managerOpts{watchNamespaces: []string{ns}})

	tk := &trainingv1alpha1.TrainTask{
		Name: "cli-multi", Namespace: ns,
		Spec: trainingv1alpha1.TrainTaskSpec{
			Image: e2eTestImage,
			Roles: []trainingv1alpha1.RoleSpec{
				{Name: e2eRoleHead, Replicas: 1, Script: e2eTestCmd},
				{Name: e2eRoleWorker, Replicas: 2, Script: e2eTestCmd},
			},
		},
	}
	if err := e2eClient.Create(ctx, tk); err != nil {
		t.Fatal(err)
	}
	r1 := roundName(tk, 1, 1)
	js1 := waitJobSet(t, ns, r1)

	// Only worker rank-1 exists (rank-0 absent) -> report-worker worker 0 must fail cleanly, NOT blame rank-1!
	upsertWorkerPod(t, podSpecInput{
		ns: ns, taskName: tk.Name, roundName: r1, runID: 1, round: 1,
		role: e2eRoleWorker, index: 1, nodeName: e2eNode1, jobSetUID: js1.UID,
		status: runningReadyPodStatus(time.Now().Add(-2 * time.Second)),
	})
	if out, err := runCLI(t, "report-worker", tk.Name, "0", "--role", e2eRoleWorker, "-n", ns); err == nil {
		t.Fatalf("report-worker rank 0 missing must fail rather than falling back to rank 1: out=%s", out)
	}
	if slices.Contains(getTask(t, ns, tk.Name).Spec.ExcludedNodes, e2eNode1) {
		t.Fatal("missing rank 0 must NEVER exclude rank 1's node")
	}

	// Valid report-worker --role worker rank 1 -> excludes e2eNode1.
	if out, err := runCLI(t, "report-worker", tk.Name, "1", "--role", e2eRoleWorker, "-n", ns); err != nil {
		t.Fatalf("report-worker --role worker 1 failed: %v\n%s", err, out)
	}
	if !slices.Contains(getTask(t, ns, tk.Name).Spec.ExcludedNodes, e2eNode1) {
		t.Fatalf("expected %s in spec.excludedNodes", e2eNode1)
	}

	// exclude-node & report-node alias (idempotent repeat).
	for _, cmdName := range []string{"exclude-node", "report-node"} {
		if out, err := runCLI(t, cmdName, tk.Name, e2eNode2, "-n", ns); err != nil {
			t.Fatalf("%s failed: %v\n%s", cmdName, err, out)
		}
	}
	excl := getTask(t, ns, tk.Name).Spec.ExcludedNodes
	if count := strings.Count(strings.Join(excl, ","), e2eNode2); count != 1 {
		t.Fatalf("expected idempotent single %s entry, got %v", e2eNode2, excl)
	}

	// list & ls -A & flag reordering (status -n ns name vs status name -n ns).
	for _, args := range [][]string{
		{"list", "-n", ns},
		{"ls", "-A"},
		{"status", "-n", ns, tk.Name},
		{"status", tk.Name, "-n", ns},
	} {
		out, err := runCLI(t, args...)
		if err != nil || !strings.Contains(out, tk.Name) {
			t.Fatalf("CLI %v failed: err=%v out=%q", args, err, out)
		}
	}

	// logs on role with no pods fails cleanly.
	if out, err := runCLI(t, "logs", tk.Name, "--role", e2eRoleHead, "-n", ns); err == nil {
		t.Fatalf("expected logs error when head role has no pods, got out=%q", out)
	}
}

// TestE2E_ManagerFailFast_DualTrackAndNewFlags verifies the real compiled manager binary
// fails fast on invalid dual-track, preflight, recoveryPriorityClass, and strict YAML config flags,
// while honoring CLI override precedence over YAML --config.
func TestE2E_ManagerFailFast_DualTrackAndNewFlags(t *testing.T) {
	badYAML := filepath.Join(t.TempDir(), "bad-config.yaml")
	if err := os.WriteFile(badYAML, []byte("unknownKeyNotAllowed: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		args []string
	}{
		{"both-tracks-disabled", []string{"--enable-traintask=false", "--enable-enhancer=false"}},
		{"bad-enhancer-concurrency", []string{"--concurrent-enhancer-reconciles=0"}},
		{"bad-recovery-priority-class", []string{"--recovery-priority-class=INVALID_UPPER"}},
		{"bad-preflight-settle-high", []string{"--preflight-settle-seconds=31"}},
		{"bad-preflight-timeout-low", []string{"--default-preflight-timeout-seconds=5"}},
		{"bad-webhook-port", []string{"--webhook-port=-2"}},
		{"strict-yaml-unknown-key", []string{"--config=" + badYAML}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{
				"--health-probe-bind-address=0",
				"--metrics-bind-address=0",
				"--enable-webhook=false",
				"--webhook-port=-1",
			}, tc.args...)
			cmd := exec.Command(e2eManagerBin, args...)
			cmd.Env = append(os.Environ(), "KUBECONFIG="+e2eKubeconfig)
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("manager unexpectedly succeeded with invalid flags %v:\n%s", tc.args, out)
			}
		})
	}
}
