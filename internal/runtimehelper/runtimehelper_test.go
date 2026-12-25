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

package runtimehelper

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const testLoopbackAddr = "127.0.0.1:0"

func TestGenerateEd25519KeyPairAndBootstrap(t *testing.T) {
	privPEM, authKey, err := GenerateEd25519KeyPair()
	if err != nil {
		t.Fatalf("GenerateEd25519KeyPair: %v", err)
	}
	if !strings.Contains(string(privPEM), "BEGIN OPENSSH PRIVATE KEY") {
		t.Fatalf("expected OpenSSH private key PEM, got %q", string(privPEM))
	}
	if !strings.HasPrefix(string(authKey), "ssh-ed25519 ") {
		t.Fatalf("expected ssh-ed25519 authorized key, got %q", string(authKey))
	}

	tmp := t.TempDir()
	fakeBin := filepath.Join(tmp, "fake-runtime")
	if err := os.WriteFile(fakeBin, []byte("#!/bin/sh\necho ok\n"), 0o755); err != nil {
		t.Fatalf("write fake binary: %v", err)
	}

	runtimeDir := filepath.Join(tmp, "runtime")
	cfg := BootstrapConfig{
		RuntimeDir:    runtimeDir,
		BinDir:        filepath.Join(runtimeDir, "bin"),
		InstallBinary: true,
		Hostfile: &HostfileBootstrap{
			JobSet: "mpi-r1-1",
			Format: "Both",
			Roles: []HostfileRole{
				{Name: "worker", Replicas: 2, Slots: 8},
			},
		},
		SSHClient: &SSHClientBootstrap{
			Port:           2222,
			PrivateKeyPath: filepath.Join(runtimeDir, "ssh-keys", "id_rsa"),
			ConfigPath:     filepath.Join(runtimeDir, "ssh", "config"),
		},
		SSHServer: &SSHServerBootstrap{
			Port:               2222,
			AuthorizedKeysPath: filepath.Join(runtimeDir, "ssh-keys", "authorized_keys"),
			ConfigPath:         filepath.Join(runtimeDir, "ssh", "sshd_config"),
		},
	}

	if err := RunBootstrap(cfg, fakeBin); err != nil {
		t.Fatalf("RunBootstrap: %v", err)
	}

	// Binary installed and ssh symlink created.
	installedBin := filepath.Join(runtimeDir, "bin", RuntimeBinaryName)
	st, err := os.Stat(installedBin)
	if err != nil || st.Mode().Perm()&0o111 == 0 {
		t.Fatalf("expected executable installed binary at %s: err=%v mode=%v", installedBin, err, st)
	}
	target, err := os.Readlink(filepath.Join(runtimeDir, "bin", "ssh"))
	if err != nil || target != RuntimeBinaryName {
		t.Fatalf("expected ssh symlink -> %s, got %q (err=%v)", RuntimeBinaryName, target, err)
	}

	// Hostfile + plain + topology.json materialized cleanly.
	hfRaw, err := os.ReadFile(filepath.Join(runtimeDir, "hostfile"))
	if err != nil {
		t.Fatalf("read hostfile: %v", err)
	}
	wantHF := "mpi-r1-1-worker-0-0.mpi-r1-1 slots=8\nmpi-r1-1-worker-0-1.mpi-r1-1 slots=8\n"
	if string(hfRaw) != wantHF {
		t.Fatalf("hostfile = %q, want %q", string(hfRaw), wantHF)
	}
	plainRaw, err := os.ReadFile(filepath.Join(runtimeDir, "hostfile.plain"))
	if err != nil {
		t.Fatalf("read hostfile.plain: %v", err)
	}
	if !strings.Contains(string(plainRaw), "mpi-r1-1-worker-0-1.mpi-r1-1\n") || strings.Contains(string(plainRaw), "slots=") {
		t.Fatalf("unexpected hostfile.plain: %q", string(plainRaw))
	}
	var topo topologyDocument
	topoRaw, err := os.ReadFile(filepath.Join(runtimeDir, "topology.json"))
	if err != nil {
		t.Fatalf("read topology.json: %v", err)
	}
	if err := json.Unmarshal(topoRaw, &topo); err != nil {
		t.Fatalf("invalid topology.json: %v (%s)", err, string(topoRaw))
	}
	if topo.JobSet != "mpi-r1-1" || len(topo.Roles) != 1 || len(topo.Roles[0].Hosts) != 2 {
		t.Fatalf("unexpected topology.json: %+v", topo)
	}

	// sshd_config uses narrow AcceptEnv (never wildcard '*').
	sshdRaw, err := os.ReadFile(filepath.Join(runtimeDir, "ssh", "sshd_config"))
	if err != nil {
		t.Fatalf("read sshd_config: %v", err)
	}
	if strings.Contains(string(sshdRaw), "AcceptEnv *") || !strings.Contains(string(sshdRaw), "AcceptEnv OMPI_*") {
		t.Fatalf("unexpected sshd_config AcceptEnv: %s", string(sshdRaw))
	}
}

func TestSSHDAndClientRoundTrip(t *testing.T) {
	tmp := t.TempDir()
	privPEM, authKey, err := GenerateEd25519KeyPair()
	if err != nil {
		t.Fatalf("GenerateEd25519KeyPair: %v", err)
	}
	wrongPrivPEM, _, err := GenerateEd25519KeyPair()
	if err != nil {
		t.Fatalf("GenerateEd25519KeyPair wrong: %v", err)
	}

	privPath := filepath.Join(tmp, "id_rsa")
	wrongPrivPath := filepath.Join(tmp, "wrong_key")
	authPath := filepath.Join(tmp, "authorized_keys")
	cfgPath := filepath.Join(tmp, "ssh_config")

	// Intentionally use 0444 to prove non-root K8s Secret mounts work without OpenSSH mode errors.
	if err := os.WriteFile(privPath, privPEM, 0o444); err != nil {
		t.Fatalf("write priv key: %v", err)
	}
	if err := os.WriteFile(wrongPrivPath, wrongPrivPEM, 0o444); err != nil {
		t.Fatalf("write wrong key: %v", err)
	}
	if err := os.WriteFile(authPath, authKey, 0o444); err != nil {
		t.Fatalf("write auth key: %v", err)
	}

	ctx := t.Context()

	srv, err := StartSSHD(ctx, SSHDConfig{
		ListenAddr:         testLoopbackAddr,
		AuthorizedKeysPath: authPath,
		BinDir:             filepath.Join(tmp, "bin"),
		BaseEnv:            []string{"PATH=" + os.Getenv("PATH")},
	})
	if err != nil {
		t.Fatalf("StartSSHD: %v", err)
	}
	defer func() { _ = srv.Close() }()

	host, portStr, err := net.SplitHostPort(srv.Addr().String())
	if err != nil {
		t.Fatalf("split addr: %v", err)
	}
	cfgText := "Host *\n  Port " + portStr + "\n  IdentityFile " + privPath + "\n  StrictHostKeyChecking no\n"
	if err := os.WriteFile(cfgPath, []byte(cfgText), 0o644); err != nil {
		t.Fatalf("write ssh config: %v", err)
	}

	// 1. Exec with OpenMPI-style flags, stdout/stderr, and remote flags after host.
	var stdout, stderr bytes.Buffer
	rc := RunSSHClient(ctx, []string{
		"-F", cfgPath, "-nx", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=no",
		host, "printf '%s\\n' hello-mpi; printf '%s\\n' err-line >&2",
	}, nil, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("ssh exec rc=%d stderr=%q", rc, stderr.String())
	}
	if strings.TrimSpace(stdout.String()) != "hello-mpi" || strings.TrimSpace(stderr.String()) != "err-line" {
		t.Fatalf("unexpected stdout=%q stderr=%q", stdout.String(), stderr.String())
	}

	// 2. Non-zero exit code propagation.
	stdout.Reset()
	stderr.Reset()
	rc = RunSSHClient(ctx, []string{"-F", cfgPath, "-n", host, "exit 42"}, nil, &stdout, &stderr)
	if rc != 42 {
		t.Fatalf("expected exit code 42, got %d (stderr=%q)", rc, stderr.String())
	}

	// 3. Stdin piping + clean EOF propagation.
	stdout.Reset()
	stderr.Reset()
	rc = RunSSHClient(ctx, []string{"-F", cfgPath, host, "cat"}, strings.NewReader("payload-from-stdin\n"), &stdout, &stderr)
	if rc != 0 || stdout.String() != "payload-from-stdin\n" {
		t.Fatalf("stdin roundtrip rc=%d stdout=%q stderr=%q", rc, stdout.String(), stderr.String())
	}

	// 4. SendEnv + AcceptEnv allowlist enforcement.
	t.Setenv("OMPI_TEST_VAR", "allowed-val")
	t.Setenv("BLOCKED_SECRET_VAR", "must-not-pass")
	stdout.Reset()
	stderr.Reset()
	rc = RunSSHClient(ctx, []string{
		"-F", cfgPath, "-n",
		"-o", "SendEnv=OMPI_*",
		"-o", "SendEnv=BLOCKED_*",
		host, `printf 'ompi=%s blocked=%s' "${OMPI_TEST_VAR:-}" "${BLOCKED_SECRET_VAR:-}"`,
	}, nil, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("SendEnv exec rc=%d stderr=%q", rc, stderr.String())
	}
	if stdout.String() != "ompi=allowed-val blocked=" {
		t.Fatalf("AcceptEnv filtering failed: got %q", stdout.String())
	}

	// 5. Unauthorized private key rejected with exit 255.
	stdout.Reset()
	stderr.Reset()
	rc = RunSSHClient(ctx, []string{"-p", portStr, "-i", wrongPrivPath, "-n", host, "echo nope"}, nil, &stdout, &stderr)
	if rc != 255 {
		t.Fatalf("expected unauthorized key exit 255, got %d", rc)
	}

	// 6. -V prints version string and exits 0.
	stdout.Reset()
	stderr.Reset()
	rc = RunSSHClient(ctx, []string{"-V"}, nil, &stdout, &stderr)
	if rc != 0 || !strings.Contains(stderr.String(), "OpenSSH") {
		t.Fatalf("expected -V version output, got rc=%d stderr=%q", rc, stderr.String())
	}

	// 7. Context cancellation terminates long-running remote command promptly.
	cancelCtx, cancelCmd := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancelCmd()
	start := time.Now()
	rc = RunSSHClient(cancelCtx, []string{"-F", cfgPath, "-n", host, "sleep 30"}, nil, &stdout, &stderr)
	if rc == 0 || time.Since(start) > 5*time.Second {
		t.Fatalf("expected canceled remote sleep to fail promptly, rc=%d elapsed=%v", rc, time.Since(start))
	}
}

func TestRunWithSSHDAndBinaryDispatch(t *testing.T) {
	tmp := t.TempDir()
	binPath := filepath.Join(tmp, "training-runtime")
	build := exec.Command("go", "build", "-o", binPath, "../../cmd/training-runtime")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build training-runtime: %v\n%s", err, string(out))
	}

	privPEM, authKey, err := GenerateEd25519KeyPair()
	if err != nil {
		t.Fatalf("GenerateEd25519KeyPair: %v", err)
	}
	privPath := filepath.Join(tmp, "id_rsa")
	authPath := filepath.Join(tmp, "authorized_keys")
	if err := os.WriteFile(privPath, privPEM, 0o444); err != nil {
		t.Fatalf("write priv: %v", err)
	}
	if err := os.WriteFile(authPath, authKey, 0o444); err != nil {
		t.Fatalf("write auth: %v", err)
	}

	// Pick an available local port.
	ln, err := net.Listen("tcp", testLoopbackAddr)
	if err != nil {
		t.Fatalf("alloc port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	// Run bootstrap via the compiled binary, then launch run-with-sshd that invokes ssh to itself.
	runtimeDir := filepath.Join(tmp, "rt")
	cfg := BootstrapConfig{
		RuntimeDir:    runtimeDir,
		BinDir:        filepath.Join(runtimeDir, "bin"),
		InstallBinary: true,
		SSHClient: &SSHClientBootstrap{
			Port:           int32(port),
			PrivateKeyPath: privPath,
			ConfigPath:     filepath.Join(runtimeDir, "ssh", "config"),
		},
	}
	cfgBytes, _ := json.Marshal(cfg)
	bootCmd := exec.Command(binPath, "bootstrap")
	bootCmd.Env = append(os.Environ(), BootstrapConfigEnv+"="+string(cfgBytes))
	if out, err := bootCmd.CombinedOutput(); err != nil {
		t.Fatalf("training-runtime bootstrap failed: %v\n%s", err, string(out))
	}

	var stdout, stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Inside run-with-sshd, PATH has runtimeDir/bin prepended so bare `ssh` uses the symlinked binary.
	t.Setenv("TRAINING_SSH_CONFIG", filepath.Join(runtimeDir, "ssh", "config"))
	rc := RunWithSSHD(ctx, SSHDConfig{
		Port:               int32(port),
		AuthorizedKeysPath: authPath,
		BinDir:             filepath.Join(runtimeDir, "bin"),
	}, []string{"/bin/sh", "-c", `ssh -n 127.0.0.1 "echo self-ssh-ok"`}, nil, &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("RunWithSSHD rc=%d stdout=%q stderr=%q", rc, stdout.String(), stderr.String())
	}
	if strings.TrimSpace(stdout.String()) != "self-ssh-ok" {
		t.Fatalf("expected self-ssh-ok, got %q (stderr=%q)", stdout.String(), stderr.String())
	}
}

func TestSSHClientVerifiesHostKeyAgainstKnownHosts(t *testing.T) {
	ctx := t.Context()
	tmp := t.TempDir()

	clientPEM, clientAuth, err := GenerateEd25519KeyPair()
	if err != nil {
		t.Fatalf("client keypair: %v", err)
	}
	hostAPEM, hostAPub, err := GenerateEd25519KeyPair()
	if err != nil {
		t.Fatalf("host A keypair: %v", err)
	}
	hostBPEM, _, err := GenerateEd25519KeyPair()
	if err != nil {
		t.Fatalf("host B keypair: %v", err)
	}
	hostCPEM, _, err := GenerateEd25519KeyPair()
	if err != nil {
		t.Fatalf("host C keypair: %v", err)
	}

	privPath := filepath.Join(tmp, "id_ed25519")
	authPath := filepath.Join(tmp, "authorized_keys")
	hostAPath := filepath.Join(tmp, "host_A")
	hostBPath := filepath.Join(tmp, "host_B")
	hostCPath := filepath.Join(tmp, "host_C")
	knownHostsPath := filepath.Join(tmp, "known_hosts")
	writeFile := func(p string, b []byte, mode os.FileMode) {
		if err := os.WriteFile(p, b, mode); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}
	writeFile(privPath, clientPEM, 0o400)
	writeFile(authPath, clientAuth, 0o400)
	writeFile(hostAPath, hostAPEM, 0o600)
	writeFile(hostBPath, hostBPEM, 0o600)
	writeFile(hostCPath, hostCPEM, 0o600)

	binDir := filepath.Join(tmp, "bin")
	startSrv := func(hostKeyPath string) *SSHDServer {
		srv, err := StartSSHD(ctx, SSHDConfig{
			ListenAddr:         testLoopbackAddr,
			AuthorizedKeysPath: authPath,
			HostKeyPath:        hostKeyPath,
			BinDir:             binDir,
			BaseEnv:            []string{"PATH=" + os.Getenv("PATH")},
		})
		if err != nil {
			t.Fatalf("StartSSHD(%s): %v", hostKeyPath, err)
		}
		return srv
	}
	srvA := startSrv(hostAPath)
	defer func() { _ = srvA.Close() }()
	srvB := startSrv(hostBPath)
	defer func() { _ = srvB.Close() }()
	srvC := startSrv(hostCPath)
	defer func() { _ = srvC.Close() }()

	host, portA, err := net.SplitHostPort(srvA.Addr().String())
	if err != nil {
		t.Fatalf("split A: %v", err)
	}
	_, portB, err := net.SplitHostPort(srvB.Addr().String())
	if err != nil {
		t.Fatalf("split B: %v", err)
	}
	_, portC, err := net.SplitHostPort(srvC.Addr().String())
	if err != nil {
		t.Fatalf("split C: %v", err)
	}

	// Pin both ports to host A's public key; host B presents a different key and
	// host C is absent from known_hosts.
	pubA := strings.TrimSpace(string(hostAPub))
	writeFile(knownHostsPath, []byte(fmt.Sprintf("[*]:%s %s\n[*]:%s %s\n", portA, pubA, portB, pubA)), 0o600)

	cfgPath := filepath.Join(tmp, "ssh_config")
	cfgText := "Host *\n  Port " + portA + "\n  IdentityFile " + privPath +
		"\n  StrictHostKeyChecking yes\n  UserKnownHostsFile " + knownHostsPath + "\n  LogLevel ERROR\n"
	writeFile(cfgPath, []byte(cfgText), 0o644)

	run := func(args ...string) (int, string, string) {
		var out, errb bytes.Buffer
		rc := RunSSHClient(ctx, args, nil, &out, &errb)
		return rc, out.String(), errb.String()
	}

	// 1. Config-driven strict verification accepts the pinned host key.
	rc, out, errs := run("-F", cfgPath, "-n", host, "echo host-A")
	if rc != 0 || strings.TrimSpace(out) != "host-A" {
		t.Fatalf("pinned host A rc=%d out=%q err=%q", rc, out, errs)
	}

	// 2. Config-driven strict verification rejects a different host key.
	rc, out, errs = run("-F", cfgPath, "-p", portB, "-n", host, "echo host-B")
	if rc != 255 || strings.TrimSpace(out) != "" {
		t.Fatalf("mismatched host B rc=%d out=%q err=%q, want rc=255", rc, out, errs)
	}

	// 3. Explicit -o options reject a mismatched key too.
	rc, out, errs = run("-p", portB, "-i", privPath, "-o", "StrictHostKeyChecking=yes",
		"-o", "UserKnownHostsFile="+knownHostsPath, "-n", host, "echo host-B")
	if rc != 255 || strings.TrimSpace(out) != "" {
		t.Fatalf("explicit strict host B rc=%d out=%q err=%q, want rc=255", rc, out, errs)
	}

	// 4. An unknown host key is rejected under strict checking.
	rc, out, errs = run("-p", portC, "-i", privPath, "-o", "StrictHostKeyChecking=yes",
		"-o", "UserKnownHostsFile="+knownHostsPath, "-n", host, "echo host-C")
	if rc != 255 || strings.TrimSpace(out) != "" {
		t.Fatalf("unknown host C rc=%d out=%q err=%q, want rc=255", rc, out, errs)
	}

	// 5. StrictHostKeyChecking=no remains an explicit opt-out for legacy callers.
	rc, out, errs = run("-p", portB, "-i", privPath, "-o", "StrictHostKeyChecking=no", "-n", host, "echo host-B")
	if rc != 0 || strings.TrimSpace(out) != "host-B" {
		t.Fatalf("strict=no host B rc=%d out=%q err=%q", rc, out, errs)
	}
}

func TestBootstrapWritesStrictHostKeyVerification(t *testing.T) {
	tmp := t.TempDir()
	hostPEM, hostPub, err := GenerateEd25519KeyPair()
	if err != nil {
		t.Fatalf("host keypair: %v", err)
	}
	privPEM, _, err := GenerateEd25519KeyPair()
	if err != nil {
		t.Fatalf("client keypair: %v", err)
	}
	runtimeDir := filepath.Join(tmp, "rt")
	keysDir := filepath.Join(runtimeDir, "ssh-keys")
	if err := os.MkdirAll(keysDir, 0o755); err != nil {
		t.Fatal(err)
	}
	hostKeyPath := filepath.Join(keysDir, "ssh_host_ed25519_key")
	if err := os.WriteFile(hostKeyPath, hostPEM, 0o400); err != nil {
		t.Fatalf("write host key: %v", err)
	}
	privPath := filepath.Join(keysDir, "id_rsa")
	if err := os.WriteFile(privPath, privPEM, 0o400); err != nil {
		t.Fatalf("write client key: %v", err)
	}
	authPath := filepath.Join(keysDir, "authorized_keys")
	if err := os.WriteFile(authPath, []byte("ssh-ed25519 AAAA placeholder\n"), 0o400); err != nil {
		t.Fatalf("write authorized keys: %v", err)
	}

	clientCfgPath := filepath.Join(runtimeDir, "ssh", "config")
	knownHostsPath := filepath.Join(runtimeDir, "ssh", "known_hosts")
	srvCfgPath := filepath.Join(runtimeDir, "ssh", "sshd_config")

	err = RunBootstrap(BootstrapConfig{
		RuntimeDir: runtimeDir,
		SSHClient: &SSHClientBootstrap{
			Port:           2222,
			PrivateKeyPath: privPath,
			ConfigPath:     clientCfgPath,
			HostKeyPath:    hostKeyPath,
			KnownHostsPath: knownHostsPath,
		},
		SSHServer: &SSHServerBootstrap{
			Port:               2222,
			AuthorizedKeysPath: authPath,
			HostKeyPath:        hostKeyPath,
			ConfigPath:         srvCfgPath,
		},
	}, "")
	if err != nil {
		t.Fatalf("RunBootstrap: %v", err)
	}

	clientRaw, err := os.ReadFile(clientCfgPath)
	if err != nil {
		t.Fatalf("read ssh config: %v", err)
	}
	for _, want := range []string{"StrictHostKeyChecking yes", "UserKnownHostsFile " + knownHostsPath} {
		if !strings.Contains(string(clientRaw), want) {
			t.Fatalf("ssh config missing %q:\n%s", want, string(clientRaw))
		}
	}
	knownRaw, err := os.ReadFile(knownHostsPath)
	if err != nil {
		t.Fatalf("read known_hosts: %v", err)
	}
	wantLine := "[*]:2222 " + strings.TrimSpace(string(hostPub))
	if !strings.Contains(string(knownRaw), wantLine) {
		t.Fatalf("known_hosts missing %q:\n%s", wantLine, string(knownRaw))
	}
	st, err := os.Stat(knownHostsPath)
	if err != nil || st.Mode().Perm() != 0o644 {
		t.Fatalf("known_hosts mode = %v (err=%v), want 0644", st.Mode().Perm(), err)
	}
	srvRaw, err := os.ReadFile(srvCfgPath)
	if err != nil {
		t.Fatalf("read sshd_config: %v", err)
	}
	if !strings.Contains(string(srvRaw), "HostKey "+hostKeyPath) {
		t.Fatalf("sshd_config must use mounted host key %s:\n%s", hostKeyPath, string(srvRaw))
	}
}

func TestBootstrapGeneratedHostKeyIsOwnerOnly(t *testing.T) {
	tmp := t.TempDir()
	privPEM, _, err := GenerateEd25519KeyPair()
	if err != nil {
		t.Fatalf("client keypair: %v", err)
	}
	runtimeDir := filepath.Join(tmp, "rt")
	keysDir := filepath.Join(runtimeDir, "ssh-keys")
	if err := os.MkdirAll(keysDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(keysDir, "id_rsa"), privPEM, 0o400); err != nil {
		t.Fatalf("write client key: %v", err)
	}
	authPath := filepath.Join(keysDir, "authorized_keys")
	if err := os.WriteFile(authPath, []byte("ssh-ed25519 AAAA placeholder\n"), 0o400); err != nil {
		t.Fatalf("write authorized keys: %v", err)
	}
	srvCfgPath := filepath.Join(runtimeDir, "ssh", "sshd_config")

	err = RunBootstrap(BootstrapConfig{
		RuntimeDir: runtimeDir,
		SSHServer: &SSHServerBootstrap{
			Port:               2222,
			AuthorizedKeysPath: authPath,
			HostKeyPath:        filepath.Join(keysDir, "ssh_host_ed25519_key"), // absent in custom Secret
			ConfigPath:         srvCfgPath,
		},
	}, "")
	if err != nil {
		t.Fatalf("RunBootstrap: %v", err)
	}

	generatedPath := filepath.Join(runtimeDir, "ssh", "ssh_host_ed25519_key")
	st, err := os.Stat(generatedPath)
	if err != nil {
		t.Fatalf("stat generated host key: %v", err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("generated host key mode = %#o, want 0600", st.Mode().Perm())
	}
	srvRaw, err := os.ReadFile(srvCfgPath)
	if err != nil {
		t.Fatalf("read sshd_config: %v", err)
	}
	if !strings.Contains(string(srvRaw), "HostKey "+generatedPath) {
		t.Fatalf("sshd_config must fall back to generated host key %s:\n%s", generatedPath, string(srvRaw))
	}
}

func TestBootstrapClientWithoutHostKeyFallsBackToPermissiveConfig(t *testing.T) {
	tmp := t.TempDir()
	privPEM, _, err := GenerateEd25519KeyPair()
	if err != nil {
		t.Fatalf("client keypair: %v", err)
	}
	runtimeDir := filepath.Join(tmp, "rt")
	keysDir := filepath.Join(runtimeDir, "ssh-keys")
	if err := os.MkdirAll(keysDir, 0o755); err != nil {
		t.Fatal(err)
	}
	privPath := filepath.Join(keysDir, "id_rsa")
	if err := os.WriteFile(privPath, privPEM, 0o400); err != nil {
		t.Fatalf("write client key: %v", err)
	}
	clientCfgPath := filepath.Join(runtimeDir, "ssh", "config")
	knownHostsPath := filepath.Join(runtimeDir, "ssh", "known_hosts")

	err = RunBootstrap(BootstrapConfig{
		RuntimeDir: runtimeDir,
		SSHClient: &SSHClientBootstrap{
			Port:           2222,
			PrivateKeyPath: privPath,
			ConfigPath:     clientCfgPath,
			HostKeyPath:    filepath.Join(keysDir, "ssh_host_ed25519_key"), // absent in custom Secret
			KnownHostsPath: knownHostsPath,
		},
	}, "")
	if err != nil {
		t.Fatalf("RunBootstrap: %v", err)
	}

	clientRaw, err := os.ReadFile(clientCfgPath)
	if err != nil {
		t.Fatalf("read ssh config: %v", err)
	}
	for _, want := range []string{"StrictHostKeyChecking no", "UserKnownHostsFile /dev/null"} {
		if !strings.Contains(string(clientRaw), want) {
			t.Fatalf("ssh config missing %q:\n%s", want, string(clientRaw))
		}
	}
}

func TestSSHDMissingHostKeyFallsBackToEphemeralSigner(t *testing.T) {
	tmp := t.TempDir()
	_, authKey, err := GenerateEd25519KeyPair()
	if err != nil {
		t.Fatalf("keypair: %v", err)
	}
	authPath := filepath.Join(tmp, "authorized_keys")
	if err := os.WriteFile(authPath, authKey, 0o400); err != nil {
		t.Fatalf("write auth key: %v", err)
	}
	srv, err := StartSSHD(t.Context(), SSHDConfig{
		ListenAddr:         testLoopbackAddr,
		AuthorizedKeysPath: authPath,
		HostKeyPath:        filepath.Join(tmp, "missing_host_key"),
		BinDir:             filepath.Join(tmp, "bin"),
		BaseEnv:            []string{"PATH=" + os.Getenv("PATH")},
	})
	if err != nil {
		t.Fatalf("StartSSHD with missing host key path: %v", err)
	}
	_ = srv.Close()
}

func TestHardeningSSHAndRunnerRegressions(t *testing.T) {
	// 1. pdsh-style "-2" flag and option flags appearing after <host> before remote command,
	// plus StrictHostKeyChecking=accept-new and StagePrivateKey (0600 copy from 0444 mount).
	tmp := t.TempDir()
	hostPEM, _, err := GenerateEd25519KeyPair()
	if err != nil {
		t.Fatal(err)
	}
	privPEM, pubAuth, err := GenerateEd25519KeyPair()
	if err != nil {
		t.Fatal(err)
	}
	keysDir := filepath.Join(tmp, "keys")
	if err := os.MkdirAll(keysDir, 0o755); err != nil {
		t.Fatal(err)
	}
	hostKeyPath := filepath.Join(keysDir, "ssh_host_ed25519_key")
	privPath := filepath.Join(keysDir, "id_rsa")
	authPath := filepath.Join(keysDir, "authorized_keys")
	_ = os.WriteFile(hostKeyPath, hostPEM, 0o444)
	_ = os.WriteFile(privPath, privPEM, 0o444)
	_ = os.WriteFile(authPath, pubAuth, 0o444)

	cfgPath := filepath.Join(tmp, "ssh", "config")
	knownPath := filepath.Join(tmp, "ssh", "known_hosts")
	if err := RunBootstrap(BootstrapConfig{
		RuntimeDir: tmp,
		SSHClient: &SSHClientBootstrap{
			Port:            2222,
			PrivateKeyPath:  privPath,
			ConfigPath:      cfgPath,
			HostKeyPath:     hostKeyPath,
			KnownHostsPath:  knownPath,
			StagePrivateKey: true,
		},
	}, ""); err != nil {
		t.Fatalf("RunBootstrap StagePrivateKey: %v", err)
	}
	stagedKey := filepath.Join(tmp, "ssh", "id_rsa")
	st, err := os.Stat(stagedKey)
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("expected staged private key with mode 0600, got st=%v err=%v", st, err)
	}

	srv, err := StartSSHD(t.Context(), SSHDConfig{
		ListenAddr:         testLoopbackAddr,
		AuthorizedKeysPath: authPath,
		HostKeyPath:        hostKeyPath,
		BinDir:             filepath.Join(tmp, "bin"),
		BaseEnv:            []string{"PATH=" + os.Getenv("PATH")},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Close() }()
	host, portStr, _ := net.SplitHostPort(srv.Addr().String())

	// pdsh order: ssh -2 -a -x -luser <host> -p <port> -F <cfg> -o StrictHostKeyChecking=accept-new echo ok
	var out, errBuf bytes.Buffer
	rc := RunSSHClient(t.Context(), []string{
		"-2", "-a", "-x", "-l", "runner", host,
		"-p", portStr, "-F", cfgPath, "-o", "StrictHostKeyChecking=accept-new",
		"printf", "pdsh-ok",
	}, nil, &out, &errBuf)
	if rc != 0 || strings.TrimSpace(out.String()) != "pdsh-ok" {
		t.Fatalf("pdsh-style SSH invocation failed: rc=%d out=%q err=%q", rc, out.String(), errBuf.String())
	}

	// 2. exitCodeFromError treats exec.ErrWaitDelay as exit code 0 (clean child exit with background grandchild FD).
	if got := exitCodeFromError(exec.ErrWaitDelay); got != 0 {
		t.Fatalf("exitCodeFromError(exec.ErrWaitDelay) = %d, want 0", got)
	}
}
