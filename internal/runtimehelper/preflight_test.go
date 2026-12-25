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
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"
)

const (
	testSuspectWorker3 = "worker:3"
	testNvidiaSMI      = "nvidia-smi"
	testNvidiaSMIPath  = "/usr/bin/nvidia-smi"
	testPOSIXShell     = "/bin/sh"
)

func TestPreflightEnvelopeRoundtripAndRedaction(t *testing.T) {
	in := PreflightFailure{
		Class:    PreflightClassComm,
		Check:    "nccl-allreduce",
		ExitCode: 42,
		Suspects: []string{testSuspectWorker3, "worker:7", testSuspectWorker3, "bad host!", "a", "b", "c"},
		Detail:   "busbw=40GB/s api_key=sk-secret-token-123456\nline2",
	}
	encoded := FormatPreflightFailure(in)
	if len(encoded) > maxPreflightEnvelopeBytes {
		t.Fatalf("encoded length %d exceeds %d", len(encoded), maxPreflightEnvelopeBytes)
	}
	if strings.Contains(encoded, "sk-secret-token-123456") {
		t.Fatalf("secret leaked into preflight envelope: %s", encoded)
	}
	if strings.ContainsRune(encoded, '\n') {
		t.Fatalf("envelope must be single-line: %q", encoded)
	}
	parsed, ok := ParsePreflightFailure("some log line\n" + encoded + "\n")
	if !ok {
		t.Fatalf("failed to parse encoded envelope: %q", encoded)
	}
	if parsed.Class != PreflightClassComm || parsed.Check != "nccl-allreduce" || parsed.ExitCode != 42 {
		t.Fatalf("unexpected parsed header: %+v", parsed)
	}
	if len(parsed.Suspects) != 4 || parsed.Suspects[0] != testSuspectWorker3 || parsed.Suspects[1] != "worker:7" {
		t.Fatalf("unexpected suspects (must dedup and cap at 4): %+v", parsed.Suspects)
	}
}

func TestExecutePreflightBuiltinGPU(t *testing.T) {
	t.Run("nvidia-smi healthy", func(t *testing.T) {
		env := PreflightEnv{
			LookPath: func(name string) (string, error) {
				if name == testNvidiaSMI {
					return testNvidiaSMIPath, nil
				}
				return "", errors.New("not found")
			},
			RunSMI: func(_ context.Context, _ string, _ ...string) ([]byte, error) {
				return []byte("0, 0\n1, 0\n"), nil
			},
		}
		var out, errBuf bytes.Buffer
		fail := ExecutePreflight(context.Background(), PreflightBootstrap{
			CheckGPU:     true,
			ExpectedGPUs: 2,
		}, &out, &errBuf, env)
		if fail != nil {
			t.Fatalf("expected GPU preflight pass, got: %+v", fail)
		}
	})

	t.Run("nvidia-smi missing GPU or ECC error", func(t *testing.T) {
		env := PreflightEnv{
			LookPath: func(name string) (string, error) {
				if name == testNvidiaSMI {
					return testNvidiaSMIPath, nil
				}
				return "", errors.New("not found")
			},
			RunSMI: func(_ context.Context, _ string, _ ...string) ([]byte, error) {
				return []byte("0, 0\n1, 3\n"), nil
			},
		}
		var out, errBuf bytes.Buffer
		fail := ExecutePreflight(context.Background(), PreflightBootstrap{
			CheckGPU:     true,
			ExpectedGPUs: 2,
		}, &out, &errBuf, env)
		if fail == nil || fail.Class != PreflightClassHardware || !strings.Contains(fail.Detail, "ECC") {
			t.Fatalf("expected ECC hardware failure, got: %+v", fail)
		}
	})

	t.Run("webhook dynamic GPU count inference", func(t *testing.T) {
		env := PreflightEnv{
			Getenv: func(k string) string {
				if k == "NVIDIA_VISIBLE_DEVICES" {
					return "GPU-0,GPU-1,GPU-2,GPU-3"
				}
				return ""
			},
			LookPath: func(name string) (string, error) {
				if name == testNvidiaSMI {
					return testNvidiaSMIPath, nil
				}
				return "", errors.New("not found")
			},
			RunSMI: func(_ context.Context, _ string, _ ...string) ([]byte, error) {
				return []byte("0, 0\n1, 0\n2, 0\n"), nil
			},
		}
		var out, errBuf bytes.Buffer
		fail := ExecutePreflight(context.Background(), PreflightBootstrap{
			CheckGPU:     true,
			ExpectedGPUs: 0, // webhook-injected
		}, &out, &errBuf, env)
		if fail == nil || fail.Class != PreflightClassHardware || !strings.Contains(fail.Detail, ">=4") {
			t.Fatalf("expected missing GPU failure against inferred 4 devices, got: %+v", fail)
		}
	})
}

func TestExecutePreflightBuiltinRDMA(t *testing.T) {
	ibDir := t.TempDir()
	port1 := filepath.Join(ibDir, "mlx5_0", "ports", "1")
	port2 := filepath.Join(ibDir, "mlx5_1", "ports", "1")
	for _, p := range []string{port1, port2} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	_ = os.WriteFile(filepath.Join(port1, "state"), []byte("4: ACTIVE\n"), 0o644)
	_ = os.WriteFile(filepath.Join(port1, "phys_state"), []byte("5: LinkUp\n"), 0o644)
	_ = os.WriteFile(filepath.Join(port1, "rate"), []byte("200 Gb/sec (4X HDR)\n"), 0o644)

	_ = os.WriteFile(filepath.Join(port2, "state"), []byte("1: DOWN\n"), 0o644)
	_ = os.WriteFile(filepath.Join(port2, "phys_state"), []byte("2: Polling\n"), 0o644)

	var out, errBuf bytes.Buffer
	env := PreflightEnv{InfinibandDir: ibDir}

	if fail := ExecutePreflight(context.Background(), PreflightBootstrap{
		CheckRDMA:       true,
		MinRDMAPorts:    1,
		MinRDMARateGbps: 200,
	}, &out, &errBuf, env); fail != nil {
		t.Fatalf("expected 1 active 200Gb/s RDMA port to pass, got: %+v", fail)
	}

	if fail := ExecutePreflight(context.Background(), PreflightBootstrap{
		CheckRDMA:    true,
		MinRDMAPorts: 2,
	}, &out, &errBuf, env); fail == nil || fail.Class != PreflightClassHardware || fail.Check != "rdma" {
		t.Fatalf("expected RDMA port count failure, got: %+v", fail)
	}

	if fail := ExecutePreflight(context.Background(), PreflightBootstrap{
		CheckRDMA:       true,
		MinRDMAPorts:    1,
		MinRDMARateGbps: 400,
	}, &out, &errBuf, env); fail == nil || fail.Class != PreflightClassHardware || !strings.Contains(fail.Detail, "400 Gb/s") {
		t.Fatalf("expected RDMA rate degradation failure, got: %+v", fail)
	}
}

func TestRunWithPreflightPassFailAndResultFile(t *testing.T) {
	tmp := t.TempDir()
	shmDir := filepath.Join(tmp, "shm")
	dataDir := filepath.Join(tmp, "data")
	if err := os.MkdirAll(shmDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		t.Fatal(err)
	}

	t.Run("passes, writes passed marker, and runs main command", func(t *testing.T) {
		passedPath := filepath.Join(tmp, "pass.ok")
		resultPath := filepath.Join(tmp, "res-pass.json")
		termLog := filepath.Join(tmp, "term-pass.log")
		var out, errBuf bytes.Buffer
		rc := RunWithPreflight(context.Background(), PreflightBootstrap{
			CheckStorage:   true,
			CheckShm:       true,
			StorageTargets: []PreflightStorageTarget{{Path: dataDir, ReadOnly: false}},
			CustomScript:   "echo custom-ok",
			ResultFilePath: resultPath,
			PassedFilePath: passedPath,
			TimeoutSeconds: 30,
		}, nil, []string{testPOSIXShell, "-c", "echo main-ran"}, nil, &out, &errBuf, PreflightEnv{
			ShmDir:             shmDir,
			TerminationLogPath: termLog,
		})
		if rc != 0 {
			t.Fatalf("RunWithPreflight rc=%d, stderr=%s", rc, errBuf.String())
		}
		if _, err := os.Stat(passedPath); err != nil {
			t.Fatalf("expected passed marker %s: %v", passedPath, err)
		}
		if !strings.Contains(out.String(), "main-ran") {
			t.Fatalf("expected main command output, got: %s", out.String())
		}
	})

	t.Run("custom failure with structured result file skips main command", func(t *testing.T) {
		passedPath := filepath.Join(tmp, "fail.ok")
		resultPath := filepath.Join(tmp, "res-fail.json")
		termLog := filepath.Join(tmp, "term-fail.log")
		var out, errBuf bytes.Buffer
		rc := RunWithPreflight(context.Background(), PreflightBootstrap{
			CustomScript:   `printf '{"class":"comm","check":"nccl","suspects":["worker:5"],"detail":"busbw 30GB/s"}' > "$TRAINING_PREFLIGHT_RESULT_FILE"; exit 7`,
			ResultFilePath: resultPath,
			PassedFilePath: passedPath,
			TimeoutSeconds: 30,
		}, nil, []string{testPOSIXShell, "-c", "echo should-not-run"}, nil, &out, &errBuf, PreflightEnv{
			ShmDir:             shmDir,
			TerminationLogPath: termLog,
		})
		if rc != 7 {
			t.Fatalf("expected exit code 7, got %d", rc)
		}
		if _, err := os.Stat(passedPath); !os.IsNotExist(err) {
			t.Fatal("passed marker must not exist on preflight failure")
		}
		if strings.Contains(out.String(), "should-not-run") {
			t.Fatal("main command must not execute after preflight failure")
		}
		raw, err := os.ReadFile(termLog)
		if err != nil {
			t.Fatalf("read termination log: %v", err)
		}
		parsed, ok := ParsePreflightFailure(string(raw))
		if !ok || parsed.Class != PreflightClassComm || parsed.Check != "nccl" ||
			len(parsed.Suspects) != 1 || parsed.Suspects[0] != "worker:5" {
			t.Fatalf("unexpected parsed termination log: ok=%v %+v raw=%q", ok, parsed, string(raw))
		}
	})

	t.Run("bootstrap writes preflight.json", func(t *testing.T) {
		rtDir := filepath.Join(tmp, "rt")
		if err := RunBootstrap(BootstrapConfig{
			RuntimeDir: rtDir,
			Preflight:  &PreflightBootstrap{RoleName: "worker", CheckGPU: true, ExpectedGPUs: 8},
		}, ""); err != nil {
			t.Fatalf("RunBootstrap failed: %v", err)
		}
		raw, err := os.ReadFile(filepath.Join(rtDir, "preflight.json"))
		if err != nil {
			t.Fatalf("read preflight.json: %v", err)
		}
		var decoded PreflightBootstrap
		if err := json.Unmarshal(raw, &decoded); err != nil || decoded.ExpectedGPUs != 8 || !decoded.CheckGPU {
			t.Fatalf("unexpected decoded preflight.json: err=%v %+v", err, decoded)
		}
	})
}

func TestRunProbe(t *testing.T) {
	tmp := t.TempDir()
	marker := filepath.Join(tmp, "preflight.passed")

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	port := ln.Addr().(*net.TCPAddr).Port

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	var errBuf bytes.Buffer
	if rc := RunProbe(context.Background(), ProbeConfig{
		RequireFile: marker,
		TCPPorts:    []int{port},
		HTTPURL:     srv.URL,
		Timeout:     2 * time.Second,
	}, &errBuf); rc == 0 {
		t.Fatal("expected probe failure while require-file is absent")
	}

	if err := os.WriteFile(marker, []byte("ok\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	errBuf.Reset()
	if rc := RunProbe(context.Background(), ProbeConfig{
		RequireFile: marker,
		TCPPorts:    []int{port},
		HTTPURL:     srv.URL,
		ExecArgs:    []string{testPOSIXShell, "-c", "exit 0"},
		Timeout:     2 * time.Second,
	}, &errBuf); rc != 0 {
		t.Fatalf("expected composite probe success, got rc=%d stderr=%s", rc, errBuf.String())
	}
}

func TestPreflightAuditRegressions(t *testing.T) {
	t.Run("custom preflight grandchild timeout does not hang", func(t *testing.T) {
		tmp := t.TempDir()
		var out, errBuf bytes.Buffer
		start := time.Now()
		fail := ExecutePreflight(context.Background(), PreflightBootstrap{
			TimeoutSeconds: 1,
			CustomScript:   "(sleep 30) & wait",
			ResultFilePath: filepath.Join(tmp, "res.json"),
		}, &out, &errBuf, PreflightEnv{ShmDir: tmp})
		elapsed := time.Since(start)
		if fail == nil || fail.Class != PreflightClassTimeout || fail.ExitCode != 124 {
			t.Fatalf("expected timeout failure (124), got %+v", fail)
		}
		if elapsed > 6*time.Second {
			t.Fatalf("custom preflight with grandchild took too long (%v); process group kill may have failed", elapsed)
		}
	})

	t.Run("single-file subPath storage target succeeds", func(t *testing.T) {
		tmp := t.TempDir()
		fPath := filepath.Join(tmp, "config.yaml")
		if err := os.WriteFile(fPath, []byte("k: v\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		var out, errBuf bytes.Buffer
		fail := ExecutePreflight(context.Background(), PreflightBootstrap{
			CheckStorage: true,
			StorageTargets: []PreflightStorageTarget{
				{Path: fPath, ReadOnly: true},
			},
		}, &out, &errBuf, PreflightEnv{ShmDir: tmp})
		if fail != nil {
			t.Fatalf("expected single-file storage target to pass preflight, got %+v", fail)
		}
	})

	t.Run("classifyCustomPreflightFailure avoids bare substring false positives", func(t *testing.T) {
		for _, benign := range []string{
			"seccomp profile blocked syscall",
			"maxid=100 ValueError in trainer",
			"ImportError in nccl_check.py",
		} {
			if cls := classifyCustomPreflightFailure(1, benign); cls != PreflightClassCustom {
				t.Fatalf("classifyCustomPreflightFailure(%q) = %q, want %q", benign, cls, PreflightClassCustom)
			}
		}
		if cls := classifyCustomPreflightFailure(1, "NVRM: Xid 79 fallen off bus"); cls != PreflightClassHardware {
			t.Fatalf("expected Xid 79 -> hardware, got %q", cls)
		}
		if cls := classifyCustomPreflightFailure(1, "NCCL error: unhandled system error"); cls != PreflightClassComm {
			t.Fatalf("expected NCCL error -> comm, got %q", cls)
		}
	})

	t.Run("context cancel during preflight does not write preflight failure to termination log", func(t *testing.T) {
		tmp := t.TempDir()
		termLog := filepath.Join(tmp, "term.log")
		cancelCtx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(100 * time.Millisecond)
			cancel()
		}()
		var out, errBuf bytes.Buffer
		rc := RunWithPreflight(cancelCtx, PreflightBootstrap{
			TimeoutSeconds: 30,
			CustomScript:   "sleep 10",
			PassedFilePath: filepath.Join(tmp, "passed"),
			ResultFilePath: filepath.Join(tmp, "result.json"),
		}, nil, []string{"true"}, nil, &out, &errBuf, PreflightEnv{
			ShmDir:             tmp,
			TerminationLogPath: termLog,
		})
		if rc == 0 {
			t.Fatal("expected non-zero exit code on cancellation")
		}
		if data, err := os.ReadFile(termLog); err == nil && strings.Contains(string(data), PreflightFailPrefix) {
			t.Fatalf("canceled preflight must not emit TRAINING_PREFLIGHT_FAIL, got: %s", string(data))
		}
	})

	t.Run("unreadable or zero RDMA rate fails when MinRDMARateGbps > 0", func(t *testing.T) {
		tmp := t.TempDir()
		portDir := filepath.Join(tmp, "mlx5_0", "ports", "1")
		if err := os.MkdirAll(portDir, 0o755); err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(portDir, "state"), []byte("4: ACTIVE\n"), 0o644)
		_ = os.WriteFile(filepath.Join(portDir, "rate"), []byte("0 Gb/sec\n"), 0o644)
		var out, errBuf bytes.Buffer
		fail := ExecutePreflight(context.Background(), PreflightBootstrap{
			CheckRDMA:       true,
			MinRDMAPorts:    1,
			MinRDMARateGbps: 100,
		}, &out, &errBuf, PreflightEnv{InfinibandDir: tmp, ShmDir: tmp})
		if fail == nil || fail.Class != PreflightClassHardware {
			t.Fatalf("expected hardware failure for 0 Gb/sec RDMA rate, got: %+v", fail)
		}
	})

	t.Run("oversized preflight result file is ignored safely", func(t *testing.T) {
		tmp := t.TempDir()
		resPath := filepath.Join(tmp, "big.json")
		_ = os.WriteFile(resPath, bytes.Repeat([]byte("a"), 20000), 0o644)
		if got, ok := readPreflightResultFile(resPath); ok {
			t.Fatalf("expected oversized result file to be rejected, got: %+v", got)
		}
	})

	t.Run("HTTP probe does not follow redirects", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
		}))
		defer srv.Close()
		var errBuf bytes.Buffer
		if rc := RunProbe(context.Background(), ProbeConfig{
			HTTPURL: srv.URL,
			Timeout: 2 * time.Second,
		}, &errBuf); rc != 0 {
			t.Fatalf("expected 302 redirect probe response to complete without following redirect, got rc=%d err=%s",
				rc, errBuf.String())
		}
	})

	t.Run("loadAuthorizedKeys handles inline trailing comments", func(t *testing.T) {
		pub, _, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		sshPub, err := ssh.NewPublicKey(pub)
		if err != nil {
			t.Fatal(err)
		}
		line := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(sshPub))) + " user#comment\n"
		tmp := filepath.Join(t.TempDir(), "authorized_keys")
		_ = os.WriteFile(tmp, []byte(line), 0o600)
		keys, err := loadAuthorizedKeys(tmp)
		if err != nil || len(keys) != 1 {
			t.Fatalf("expected 1 parsed key with inline # comment, got len=%d err=%v", len(keys), err)
		}
	})

	t.Run("ssh client first-wins -o, user@host precedence, and missing -F error", func(t *testing.T) {
		parsed, err := parseSSHClientArgs([]string{
			"-o", "Port=2222", "-o", "Port=3333", "-o", "User=cfguser", "alice@worker-0", "echo", "hi",
		})
		if err != nil {
			t.Fatalf("parseSSHClientArgs: %v", err)
		}
		if parsed.port != 2222 || parsed.user != "alice" {
			t.Fatalf("expected port=2222 user=alice, got port=%d user=%q", parsed.port, parsed.user)
		}
		var out, errBuf bytes.Buffer
		rc := RunSSHClient(context.Background(), []string{
			"-F", filepath.Join(t.TempDir(), "nonexistent.cfg"), "worker-0", "echo", "hi",
		}, nil, &out, &errBuf)
		if rc != 255 || !strings.Contains(errBuf.String(), "nonexistent.cfg") {
			t.Fatalf("expected explicit missing -F error, got rc=%d stderr=%q", rc, errBuf.String())
		}
	})
}

func TestPreflightHardeningRegressions(t *testing.T) {
	t.Run("RunProbe pass-if-file short-circuits TCP check only after require-file", func(t *testing.T) {
		tmp := t.TempDir()
		reqFile := filepath.Join(tmp, "preflight.passed")
		holdFile := filepath.Join(tmp, "debug.holding")
		_ = os.WriteFile(holdFile, []byte("1\n"), 0o644)

		var errBuf bytes.Buffer
		// While preflight require-file is absent, pass-if-file must NOT bypass preflight gating.
		if rc := RunProbe(context.Background(), ProbeConfig{
			RequireFile: reqFile,
			PassIfFile:  holdFile,
			TCPPorts:    []int{1}, // closed port
			Timeout:     time.Second,
		}, &errBuf); rc == 0 {
			t.Fatal("pass-if-file must not bypass missing require-file")
		}
		// Once require-file exists (or is unset), pass-if-file short-circuits readyCheck TCP probe.
		_ = os.WriteFile(reqFile, []byte("ok\n"), 0o644)
		errBuf.Reset()
		if rc := RunProbe(context.Background(), ProbeConfig{
			RequireFile: reqFile,
			PassIfFile:  holdFile,
			TCPPorts:    []int{1},
			Timeout:     time.Second,
		}, &errBuf); rc != 0 {
			t.Fatalf("expected pass-if-file to short-circuit probe with rc=0, got rc=%d err=%s", rc, errBuf.String())
		}
	})

	t.Run("rocm-smi and npu-smi verify visible device count >= ExpectedGPUs", func(t *testing.T) {
		tmp := t.TempDir()
		env := PreflightEnv{
			DevDir: filepath.Join(tmp, "empty-dev"),
			ShmDir: tmp,
			LookPath: func(name string) (string, error) {
				if name == "rocm-smi" {
					return "/usr/bin/rocm-smi", nil
				}
				return "", os.ErrNotExist
			},
			RunSMI: func(_ context.Context, _ string, _ ...string) ([]byte, error) {
				return []byte("GPU[0] : Unique ID: 0x111\n"), nil
			},
		}
		var out, errBuf bytes.Buffer
		fail := ExecutePreflight(
			context.Background(), PreflightBootstrap{CheckGPU: true, ExpectedGPUs: 2}, &out, &errBuf, env,
		)
		if fail == nil || fail.Class != PreflightClassHardware ||
			!strings.Contains(fail.Detail, "expected >=2 healthy GPUs, rocm-smi found 1") {
			t.Fatalf("expected rocm-smi count mismatch failure, got: %+v", fail)
		}
		if ok := ExecutePreflight(
			context.Background(), PreflightBootstrap{CheckGPU: true, ExpectedGPUs: 1}, &out, &errBuf, env,
		); ok != nil {
			t.Fatalf("expected 1 AMD GPU to pass when expected=1, got: %+v", ok)
		}
	})
}
