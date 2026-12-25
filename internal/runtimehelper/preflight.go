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
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"

	"github.com/scclabs/training/pkg/naming"
)

const (
	// PreflightClassHardware identifies a local GPU/RDMA hardware failure.
	PreflightClassHardware = "hardware"
	// PreflightClassComm identifies a collective or fabric communication failure.
	PreflightClassComm = "comm"
	// PreflightClassStorage identifies a storage mount or /dev/shm failure.
	PreflightClassStorage = "storage"
	// PreflightClassConfig identifies a deterministic script/command/config failure.
	PreflightClassConfig = "config"
	// PreflightClassTimeout identifies a preflight execution timeout.
	PreflightClassTimeout = "timeout"
	// PreflightClassCustom identifies an unclassified non-zero custom preflight exit.
	PreflightClassCustom = "custom"

	defaultTerminationLogPath = "/dev/termination-log"
	preflightCheckGPU         = "gpu"
	preflightCheckRDMA        = "rdma"
	maxPreflightEnvelopeBytes = 1024
	maxPreflightSuspects      = 4
	maxPreflightTailBytes     = 4096
	smiCheckTimeout           = 10 * time.Second
)

// PreflightResultFile is the optional JSON payload written by custom preflight scripts
// to $TRAINING_PREFLIGHT_RESULT_FILE before exiting non-zero.
type PreflightResultFile struct {
	Class    string   `json:"class,omitempty"`
	Check    string   `json:"check,omitempty"`
	Suspects []string `json:"suspects,omitempty"`
	Detail   string   `json:"detail,omitempty"`
}

// PreflightFailure represents a parsed structured preflight termination record.
type PreflightFailure struct {
	Class    string
	Check    string
	ExitCode int32
	Suspects []string
	Detail   string
}

// PreflightEnv provides injectable OS dependencies for deterministic testing.
type PreflightEnv struct {
	DevDir             string
	InfinibandDir      string
	ShmDir             string
	TerminationLogPath string
	Getenv             func(string) string
	LookPath           func(string) (string, error)
	RunSMI             func(ctx context.Context, name string, args ...string) ([]byte, error)
}

func defaultPreflightEnv() PreflightEnv {
	return PreflightEnv{
		DevDir:             "/dev",
		InfinibandDir:      "/sys/class/infiniband",
		ShmDir:             naming.PlatformShmPath,
		TerminationLogPath: defaultTerminationLogPath,
		Getenv:             os.Getenv,
		LookPath:           exec.LookPath,
		RunSMI: func(ctx context.Context, name string, args ...string) ([]byte, error) {
			cmd := exec.CommandContext(ctx, name, args...)
			var stdout, stderr bytes.Buffer
			cmd.Stdout = &stdout
			cmd.Stderr = &stderr
			err := cmd.Run()
			if err != nil {
				if stderr.Len() > 0 {
					return stderr.Bytes(), err
				}
				return stdout.Bytes(), err
			}
			return stdout.Bytes(), nil
		},
	}
}

func (e PreflightEnv) withDefaults() PreflightEnv {
	d := defaultPreflightEnv()
	if e.DevDir == "" {
		e.DevDir = d.DevDir
	}
	if e.InfinibandDir == "" {
		e.InfinibandDir = d.InfinibandDir
	}
	if e.ShmDir == "" {
		e.ShmDir = d.ShmDir
	}
	if e.TerminationLogPath == "" {
		e.TerminationLogPath = d.TerminationLogPath
	}
	if e.Getenv == nil {
		e.Getenv = d.Getenv
	}
	if e.LookPath == nil {
		e.LookPath = d.LookPath
	}
	if e.RunSMI == nil {
		e.RunSMI = d.RunSMI
	}
	return e
}

// FormatPreflightFailure encodes f into a compact single-line redacted envelope <= 1024 bytes.
func FormatPreflightFailure(f PreflightFailure) string {
	cls := normalizePreflightClass(f.Class)
	if cls == "" {
		cls = PreflightClassCustom
	}
	chk := sanitizeToken(f.Check, 32)
	if chk == "" {
		chk = "preflight"
	}
	rc := f.ExitCode
	if rc == 0 {
		rc = 1
	}
	suspects := sanitizeSuspects(f.Suspects)
	suspectStr := "-"
	if len(suspects) > 0 {
		suspectStr = strings.Join(suspects, ",")
	}
	prefix := fmt.Sprintf("%sclass=%s check=%s exit=%d suspects=%s detail=",
		PreflightFailPrefix, cls, chk, rc, suspectStr)
	detail := sanitizeSingleLineSpace(naming.RedactSecrets(f.Detail))
	if detail == "" {
		detail = fmt.Sprintf("preflight %s check failed (exit %d)", chk, rc)
	}
	rem := max(maxPreflightEnvelopeBytes-len(prefix), 16)
	if len(detail) > rem {
		detail = naming.TruncateTailUTF8(detail, rem)
	}
	return prefix + detail
}

// ParsePreflightFailure parses a container termination message containing a
// TRAINING_PREFLIGHT_FAIL v1 envelope.
func ParsePreflightFailure(msg string) (PreflightFailure, bool) {
	_, rest, ok := strings.Cut(msg, PreflightFailPrefix)
	if !ok {
		return PreflightFailure{}, false
	}
	line, _, _ := strings.Cut(rest, "\n")
	line = strings.TrimSpace(line)
	if line == "" {
		return PreflightFailure{}, false
	}
	var out PreflightFailure
	header, detail, hasDetail := strings.Cut(line, "detail=")
	if hasDetail {
		header = strings.TrimSpace(header)
		out.Detail = strings.TrimSpace(detail)
	}
	for tok := range strings.FieldsSeq(header) {
		k, v, ok := strings.Cut(tok, "=")
		if !ok {
			continue
		}
		switch k {
		case "class":
			out.Class = normalizePreflightClass(v)
		case "check":
			out.Check = sanitizeToken(v, 32)
		case "exit":
			if n, err := strconv.Atoi(v); err == nil {
				out.ExitCode = int32(n)
			}
		case "suspects":
			if v != "" && v != "-" {
				out.Suspects = sanitizeSuspects(strings.Split(v, ","))
			}
		}
	}
	if out.Class == "" {
		out.Class = PreflightClassCustom
	}
	if out.ExitCode == 0 {
		out.ExitCode = 1
	}
	return out, true
}

// RunWithPreflight optionally starts in-process sshd, executes built-in and custom
// preflight checks, writes the atomic passed marker, and runs mainCmdArgs in-place.
func RunWithPreflight(
	ctx context.Context,
	pfCfg PreflightBootstrap,
	sshdCfg *SSHDConfig,
	mainCmdArgs []string,
	stdin io.Reader,
	stdout, stderr io.Writer,
	env PreflightEnv,
) int {
	if stdout == nil {
		stdout = os.Stdout
	}
	if stderr == nil {
		stderr = os.Stderr
	}
	env = env.withDefaults()

	if len(mainCmdArgs) == 0 {
		_, _ = fmt.Fprintln(stderr, "training-runtime: preflight-run requires a target command after --")
		return 2
	}

	binDir := RuntimeBinDir
	if sshdCfg != nil && sshdCfg.BinDir != "" {
		binDir = sshdCfg.BinDir
	}
	_ = os.Setenv("PATH", PrependPath(os.Getenv("PATH"), binDir))

	if sshdCfg != nil {
		sshdCtx, cancelSSHD := context.WithCancel(context.Background())
		defer cancelSSHD()
		srv, err := StartSSHD(sshdCtx, *sshdCfg)
		if err != nil {
			fail := PreflightFailure{
				Class:    PreflightClassConfig,
				Check:    "sshd",
				ExitCode: 1,
				Detail:   fmt.Sprintf("failed to start in-process sshd: %v", err),
			}
			writePreflightTermination(fail, env.TerminationLogPath, stderr)
			return 1
		}
		defer func() { _ = srv.Close() }()
	}

	passedPath := pfCfg.PassedFilePath
	if passedPath == "" {
		passedPath = PreflightPassedPath
	}
	_ = os.Remove(passedPath)

	resultPath := pfCfg.ResultFilePath
	if resultPath == "" {
		resultPath = PreflightResultPath
	}
	_ = os.Setenv(PreflightResultEnv, resultPath)
	_ = os.Remove(resultPath)

	if errors.Is(ctx.Err(), context.Canceled) {
		return 143
	}
	if fail := ExecutePreflight(ctx, pfCfg, stdout, stderr, env); fail != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			return 143
		}
		writePreflightTermination(*fail, env.TerminationLogPath, stderr)
		if fail.ExitCode > 0 && fail.ExitCode <= 255 {
			return int(fail.ExitCode)
		}
		return 1
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return 143
	}

	if err := writePassedMarker(passedPath); err != nil {
		fail := PreflightFailure{
			Class:    PreflightClassStorage,
			Check:    "runtime",
			ExitCode: 1,
			Detail:   fmt.Sprintf("failed to write preflight passed marker %s: %v", passedPath, err),
		}
		writePreflightTermination(fail, env.TerminationLogPath, stderr)
		return 1
	}

	return execWithSignalForwarding(ctx, mainCmdArgs, stdin, stdout, stderr)
}

// ExecutePreflight runs all enabled built-in checks followed by the optional custom
// preflight command/script under a unified timeout budget.
func ExecutePreflight(
	ctx context.Context,
	cfg PreflightBootstrap,
	stdout, stderr io.Writer,
	env PreflightEnv,
) *PreflightFailure {
	env = env.withDefaults()
	timeoutSec := cfg.TimeoutSeconds
	if timeoutSec <= 0 {
		timeoutSec = 180
	}
	pfCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutSec)*time.Second)
	defer cancel()

	if cfg.CheckStorage || cfg.CheckShm {
		if fail := checkStoragePreflightWithContext(pfCtx, cfg, env); fail != nil {
			return fail
		}
	}
	if cfg.CheckGPU {
		if fail := checkGPUPreflight(pfCtx, cfg, env); fail != nil {
			return fail
		}
	}
	if cfg.CheckRDMA {
		if fail := checkRDMAPreflight(cfg, env); fail != nil {
			return fail
		}
	}
	if cfg.CustomScript != "" || len(cfg.CustomCommand) > 0 {
		if fail := runCustomPreflight(pfCtx, cfg, stdout, stderr, env); fail != nil {
			return fail
		}
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return nil
	}
	_, _ = fmt.Fprintln(stdout, "[training-preflight] all checks passed")
	return nil
}

func checkStoragePreflightWithContext(ctx context.Context, cfg PreflightBootstrap, env PreflightEnv) *PreflightFailure {
	done := make(chan *PreflightFailure, 1)
	go func() {
		done <- checkStoragePreflight(cfg, env)
	}()
	select {
	case fail := <-done:
		return fail
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.Canceled) {
			return nil
		}
		return &PreflightFailure{
			Class:    PreflightClassTimeout,
			Check:    PreflightClassStorage,
			ExitCode: 124,
			Detail:   fmt.Sprintf("storage preflight timed out after %ds", cfg.TimeoutSeconds),
		}
	}
}

func checkStoragePreflight(cfg PreflightBootstrap, env PreflightEnv) *PreflightFailure {
	for _, target := range cfg.StorageTargets {
		if strings.TrimSpace(target.Path) == "" {
			continue
		}
		st, err := os.Stat(target.Path)
		if err != nil {
			return &PreflightFailure{
				Class:    PreflightClassStorage,
				Check:    PreflightClassStorage,
				ExitCode: 1,
				Detail:   fmt.Sprintf("storage path %s not accessible: %v", target.Path, err),
			}
		}
		if !st.IsDir() {
			if err := probeFileAccessible(target.Path, target.ReadOnly); err != nil {
				return &PreflightFailure{
					Class:    PreflightClassStorage,
					Check:    PreflightClassStorage,
					ExitCode: 1,
					Detail:   fmt.Sprintf("storage file %s not accessible: %v", target.Path, err),
				}
			}
			continue
		}
		if !target.ReadOnly {
			if err := probeDirWritable(target.Path); err != nil {
				return &PreflightFailure{
					Class:    PreflightClassStorage,
					Check:    PreflightClassStorage,
					ExitCode: 1,
					Detail:   fmt.Sprintf("storage path %s not writable: %v", target.Path, err),
				}
			}
		}
	}
	if cfg.CheckShm {
		st, err := os.Stat(env.ShmDir)
		if err != nil || !st.IsDir() {
			return &PreflightFailure{
				Class:    PreflightClassStorage,
				Check:    "shm",
				ExitCode: 1,
				Detail:   fmt.Sprintf("shared memory path %s not accessible", env.ShmDir),
			}
		}
		if err := probeDirWritable(env.ShmDir); err != nil {
			return &PreflightFailure{
				Class:    PreflightClassStorage,
				Check:    "shm",
				ExitCode: 1,
				Detail:   fmt.Sprintf("shared memory path %s not writable: %v", env.ShmDir, err),
			}
		}
	}
	return nil
}

func probeDirWritable(dir string) error {
	f, err := os.CreateTemp(dir, ".training-preflight-*")
	if err != nil {
		return err
	}
	name := f.Name()
	_, wErr := f.WriteString("ok")
	cErr := f.Close()
	_ = os.Remove(name)
	if wErr != nil {
		return wErr
	}
	return cErr
}

func checkGPUPreflight(ctx context.Context, cfg PreflightBootstrap, env PreflightEnv) *PreflightFailure {
	expected := int(cfg.ExpectedGPUs)
	if expected <= 0 {
		expected = inferExpectedGPUs(env)
	}
	if _, err := env.LookPath("nvidia-smi"); err == nil {
		smiCtx, cancel := context.WithTimeout(ctx, smiCheckTimeout)
		out, runErr := env.RunSMI(smiCtx, "nvidia-smi",
			"--query-gpu=index,ecc.errors.uncorrected.volatile.total",
			"--format=csv,noheader")
		cancel()
		if runErr != nil {
			if errors.Is(ctx.Err(), context.Canceled) {
				return nil
			}
			return &PreflightFailure{
				Class:    PreflightClassHardware,
				Check:    preflightCheckGPU,
				ExitCode: 1,
				Detail:   fmt.Sprintf("nvidia-smi failed: %s (%v)", strings.TrimSpace(string(out)), runErr),
			}
		}
		count := 0
		for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			parts := strings.Split(line, ",")
			if len(parts) < 2 {
				continue
			}
			if _, err := strconv.Atoi(strings.TrimSpace(parts[0])); err != nil {
				continue
			}
			count++
			eccStr := strings.TrimSpace(parts[1])
			if n, err := strconv.ParseInt(eccStr, 10, 64); err == nil && n > 0 {
				return &PreflightFailure{
					Class:    PreflightClassHardware,
					Check:    preflightCheckGPU,
					ExitCode: 1,
					Detail:   fmt.Sprintf("GPU %s reported %d uncorrected volatile ECC errors", strings.TrimSpace(parts[0]), n),
				}
			}
		}
		want := max(expected, 1)
		if count < want {
			return &PreflightFailure{
				Class:    PreflightClassHardware,
				Check:    preflightCheckGPU,
				ExitCode: 1,
				Detail:   fmt.Sprintf("expected >=%d healthy GPUs, nvidia-smi found %d", want, count),
			}
		}
		return nil
	}

	if _, err := env.LookPath("rocm-smi"); err == nil {
		smiCtx, cancel := context.WithTimeout(ctx, smiCheckTimeout)
		out, runErr := env.RunSMI(smiCtx, "rocm-smi", "--showid")
		cancel()
		if runErr != nil {
			if errors.Is(ctx.Err(), context.Canceled) {
				return nil
			}
			return &PreflightFailure{
				Class:    PreflightClassHardware,
				Check:    preflightCheckGPU,
				ExitCode: 1,
				Detail:   fmt.Sprintf("rocm-smi failed: %s (%v)", strings.TrimSpace(string(out)), runErr),
			}
		}
		count := countROCmSMIDevices(string(out))
		if count == 0 {
			count = countAcceleratorDevices(env.DevDir)
		}
		want := max(expected, 1)
		if count < want {
			return &PreflightFailure{
				Class:    PreflightClassHardware,
				Check:    preflightCheckGPU,
				ExitCode: 1,
				Detail:   fmt.Sprintf("expected >=%d healthy GPUs, rocm-smi found %d", want, count),
			}
		}
		return nil
	}

	if _, err := env.LookPath("npu-smi"); err == nil {
		smiCtx, cancel := context.WithTimeout(ctx, smiCheckTimeout)
		out, runErr := env.RunSMI(smiCtx, "npu-smi", "info")
		cancel()
		if runErr != nil {
			if errors.Is(ctx.Err(), context.Canceled) {
				return nil
			}
			return &PreflightFailure{
				Class:    PreflightClassHardware,
				Check:    preflightCheckGPU,
				ExitCode: 1,
				Detail:   fmt.Sprintf("npu-smi failed: %s (%v)", strings.TrimSpace(string(out)), runErr),
			}
		}
		count := countNPUSMIDevices(string(out))
		if count == 0 {
			count = countAcceleratorDevices(env.DevDir)
		}
		want := max(expected, 1)
		if count < want {
			return &PreflightFailure{
				Class:    PreflightClassHardware,
				Check:    preflightCheckGPU,
				ExitCode: 1,
				Detail:   fmt.Sprintf("expected >=%d healthy NPUs, npu-smi found %d", want, count),
			}
		}
		return nil
	}

	// Fallback for minimal images without vendor SMI binaries: verify accelerator device nodes.
	devCount := countAcceleratorDevices(env.DevDir)
	want := max(expected, 1)
	if devCount < want {
		return &PreflightFailure{
			Class:    PreflightClassHardware,
			Check:    preflightCheckGPU,
			ExitCode: 1,
			Detail:   fmt.Sprintf("expected >=%d accelerator devices under %s, found %d", want, env.DevDir, devCount),
		}
	}
	return nil
}

func inferExpectedGPUs(env PreflightEnv) int {
	for _, key := range []string{
		"NVIDIA_VISIBLE_DEVICES", "CUDA_VISIBLE_DEVICES",
		"ROCR_VISIBLE_DEVICES", "HIP_VISIBLE_DEVICES", "ASCEND_RT_VISIBLE_DEVICES",
	} {
		v := strings.TrimSpace(env.Getenv(key))
		if v == "" || v == "all" || v == "none" || v == "void" || v == "NoDevFiles" {
			continue
		}
		n := 0
		for item := range strings.SplitSeq(v, ",") {
			if strings.TrimSpace(item) != "" {
				n++
			}
		}
		if n > 0 {
			return n
		}
	}
	return countAcceleratorDevices(env.DevDir)
}

func countROCmSMIDevices(out string) int {
	seen := make(map[string]struct{})
	for line := range strings.SplitSeq(out, "\n") {
		lower := strings.ToLower(strings.TrimSpace(line))
		_, rest, ok := strings.Cut(lower, "gpu[")
		if !ok {
			continue
		}
		id, _, ok := strings.Cut(rest, "]")
		id = strings.TrimSpace(id)
		if !ok || id == "" {
			continue
		}
		if _, err := strconv.Atoi(id); err == nil {
			seen[id] = struct{}{}
		}
	}
	return len(seen)
}

var npuTableRowRE = regexp.MustCompile(`^\|\s*(\d+)\s+[A-Za-z0-9_-]+`)

func countNPUSMIDevices(out string) int {
	count := 0
	for line := range strings.SplitSeq(out, "\n") {
		trimmed := strings.TrimSpace(line)
		if npuTableRowRE.MatchString(trimmed) {
			count++
			continue
		}
		lower := strings.ToLower(trimmed)
		if strings.HasPrefix(lower, "npu id") && strings.Contains(lower, ":") {
			count++
		}
	}
	return count
}

func countAcceleratorDevices(devDir string) int {
	entries, err := os.ReadDir(devDir)
	if err != nil {
		return 0
	}
	count := 0
	hasKFD := false
	for _, e := range entries {
		name := e.Name()
		if name == "kfd" {
			hasKFD = true
			continue
		}
		if hasNumberedPrefix(name, "nvidia") || hasNumberedPrefix(name, "davinci") {
			count++
		}
	}
	if count == 0 && hasKFD {
		if driEntries, driErr := os.ReadDir(filepath.Join(devDir, "dri")); driErr == nil {
			for _, de := range driEntries {
				if hasNumberedPrefix(de.Name(), "renderD") {
					count++
				}
			}
		}
		if count == 0 {
			return 1
		}
	}
	return count
}

func hasNumberedPrefix(name, prefix string) bool {
	if !strings.HasPrefix(name, prefix) || len(name) <= len(prefix) {
		return false
	}
	for i := len(prefix); i < len(name); i++ {
		if name[i] < '0' || name[i] > '9' {
			return false
		}
	}
	return true
}

func checkRDMAPreflight(cfg PreflightBootstrap, env PreflightEnv) *PreflightFailure {
	hcas, err := os.ReadDir(env.InfinibandDir)
	if err != nil || len(hcas) == 0 {
		return &PreflightFailure{
			Class:    PreflightClassHardware,
			Check:    preflightCheckRDMA,
			ExitCode: 1,
			Detail:   fmt.Sprintf("no RDMA HCA devices found under %s", env.InfinibandDir),
		}
	}
	activePorts := 0
	var inactiveSummary []string
	var slowSummary []string
	for _, hca := range hcas {
		portsDir := filepath.Join(env.InfinibandDir, hca.Name(), "ports")
		ports, err := os.ReadDir(portsDir)
		if err != nil {
			continue
		}
		for _, port := range ports {
			portPath := filepath.Join(portsDir, port.Name())
			stateRaw, stateErr := os.ReadFile(filepath.Join(portPath, "state"))
			if stateErr != nil {
				continue
			}
			state := strings.TrimSpace(string(stateRaw))
			physRaw, physErr := os.ReadFile(filepath.Join(portPath, "phys_state"))
			phys := strings.TrimSpace(string(physRaw))
			isActive := strings.Contains(strings.ToUpper(state), "ACTIVE")
			physOK := physErr != nil || phys == "" || strings.Contains(strings.ToLower(phys), "linkup")
			if !isActive || !physOK {
				inactiveSummary = append(inactiveSummary, fmt.Sprintf("%s:%s(%s)", hca.Name(), port.Name(), state))
				continue
			}
			activePorts++
			if cfg.MinRDMARateGbps > 0 {
				rateRaw, rateErr := os.ReadFile(filepath.Join(portPath, "rate"))
				if rateErr != nil {
					slowSummary = append(slowSummary, fmt.Sprintf("%s:%s(unreadable)", hca.Name(), port.Name()))
				} else if rate, ok := parseRDMARateGbps(string(rateRaw)); !ok {
					slowSummary = append(slowSummary, fmt.Sprintf("%s:%s(%s)", hca.Name(), port.Name(), strings.TrimSpace(string(rateRaw))))
				} else if rate < float64(cfg.MinRDMARateGbps) {
					slowSummary = append(slowSummary, fmt.Sprintf("%s:%s(%.0fGb/s)", hca.Name(), port.Name(), rate))
				}
			}
		}
	}
	minPorts := max(int(cfg.MinRDMAPorts), 1)
	if activePorts < minPorts {
		detail := fmt.Sprintf("expected >=%d ACTIVE RDMA ports, found %d", minPorts, activePorts)
		if len(inactiveSummary) > 0 {
			detail += " (inactive: " + strings.Join(inactiveSummary[:min(len(inactiveSummary), 4)], ",") + ")"
		}
		return &PreflightFailure{
			Class:    PreflightClassHardware,
			Check:    preflightCheckRDMA,
			ExitCode: 1,
			Detail:   detail,
		}
	}
	if len(slowSummary) > 0 {
		return &PreflightFailure{
			Class:    PreflightClassHardware,
			Check:    preflightCheckRDMA,
			ExitCode: 1,
			Detail: fmt.Sprintf("RDMA port rate below %d Gb/s: %s",
				cfg.MinRDMARateGbps, strings.Join(slowSummary[:min(len(slowSummary), 4)], ",")),
		}
	}
	return nil
}

func parseRDMARateGbps(raw string) (float64, bool) {
	fields := strings.Fields(strings.TrimSpace(raw))
	if len(fields) == 0 {
		return 0, false
	}
	val, err := strconv.ParseFloat(fields[0], 64)
	if err != nil || val <= 0 {
		return 0, false
	}
	return val, true
}

func runCustomPreflight(
	ctx context.Context,
	cfg PreflightBootstrap,
	stdout, stderr io.Writer,
	env PreflightEnv,
) *PreflightFailure {
	var cmd *exec.Cmd
	if cfg.CustomScript != "" {
		shell := "/bin/sh"
		if bashPath, err := env.LookPath("bash"); err == nil && bashPath != "" {
			shell = bashPath
		}
		cmd = exec.CommandContext(ctx, shell, "-c", cfg.CustomScript)
	} else {
		args := append([]string{}, cfg.CustomCommand[1:]...)
		args = append(args, cfg.CustomArgs...)
		cmd = exec.CommandContext(ctx, cfg.CustomCommand[0], args...)
	}

	tail := newBoundedTailBuffer(maxPreflightTailBytes)
	cmd.Stdout = io.MultiWriter(stdout, tail)
	cmd.Stderr = io.MultiWriter(stderr, tail)
	cmd.Env = os.Environ()
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process != nil {
			return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		return nil
	}
	cmd.WaitDelay = 2 * time.Second

	err := cmd.Run()
	if err == nil || (errors.Is(err, exec.ErrWaitDelay) && ctx.Err() == nil) {
		return nil
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return nil
	}

	rc := int32(exitCodeFromError(err))
	if rc == 0 {
		rc = 1
	}

	resultPath := cfg.ResultFilePath
	if resultPath == "" {
		resultPath = PreflightResultPath
	}
	if res, ok := readPreflightResultFile(resultPath); ok {
		cls := normalizePreflightClass(res.Class)
		if cls == "" {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				cls = PreflightClassTimeout
			} else {
				cls = classifyCustomPreflightFailure(rc, tail.String())
			}
		}
		detail := strings.TrimSpace(res.Detail)
		if detail == "" {
			detail = strings.TrimSpace(tail.String())
		}
		return &PreflightFailure{
			Class:    cls,
			Check:    res.Check,
			ExitCode: rc,
			Suspects: res.Suspects,
			Detail:   detail,
		}
	}

	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		detail := strings.TrimSpace(tail.String())
		if detail == "" {
			detail = fmt.Sprintf("custom preflight timed out after %ds", cfg.TimeoutSeconds)
		}
		return &PreflightFailure{
			Class:    PreflightClassTimeout,
			Check:    "custom",
			ExitCode: 124,
			Detail:   detail,
		}
	}

	tailStr := strings.TrimSpace(tail.String())
	if tailStr == "" {
		tailStr = fmt.Sprintf("custom preflight exited with code %d", rc)
	}
	return &PreflightFailure{
		Class:    classifyCustomPreflightFailure(rc, tailStr),
		Check:    "custom",
		ExitCode: rc,
		Detail:   tailStr,
	}
}

var (
	customHardwareFaultPatterns = []*regexp.Regexp{
		regexp.MustCompile(`(?i)\bxid(?:\s*\([^)]{1,32}\))?[\s:=#]*\d+\b`),
		regexp.MustCompile(`(?i)\b(?:ecc error|uncorrectable.*ecc|ecc.*uncorrectable|hbm ecc)\b`),
		regexp.MustCompile(`(?i)\bcuda error:\s*(?:hardware|ecc|illegal|uncorrectable|unknown|launch failure|devices-busy)`),
		regexp.MustCompile(`(?i)\b(?:hip error|gpu reset|aicore error)\b`),
	}
	customCommFaultPatterns = []*regexp.Regexp{
		regexp.MustCompile(`(?i)\bnccl\b.*(?:error|unhandled|timeout|watchdog|remote|system error|internal error|failure|fault)`),
		regexp.MustCompile(`(?i)\brccl\b.*(?:error|timeout|watchdog|fail)`),
		regexp.MustCompile(`(?i)\bhccl\b.*(?:error|timeout|fail|abort)`),
		regexp.MustCompile(`(?i)\brdma\b.*(?:error|fail|timeout|disconnect|broken|fatal|retry exceeded)`),
		regexp.MustCompile(`(?i)\b(?:ibv_[a-z0-9_]+|mlx5_[a-z0-9_]*)\b.*(?:fail|err|timeout|fatal|local protection|retry exceeded)`),
	}
)

func probeFileAccessible(filePath string, readOnly bool) error {
	flag := os.O_RDONLY
	if !readOnly {
		flag = os.O_RDWR | os.O_APPEND
	}
	f, err := os.OpenFile(filePath, flag, 0)
	if err != nil {
		return err
	}
	return f.Close()
}

func classifyCustomPreflightFailure(exitCode int32, output string) string {
	switch exitCode {
	case 2, 126, 127:
		return PreflightClassConfig
	}
	for _, re := range customHardwareFaultPatterns {
		if re.MatchString(output) {
			return PreflightClassHardware
		}
	}
	for _, re := range customCommFaultPatterns {
		if re.MatchString(output) {
			return PreflightClassComm
		}
	}
	return PreflightClassCustom
}

func readPreflightResultFile(path string) (PreflightResultFile, bool) {
	f, err := os.Open(path)
	if err != nil {
		return PreflightResultFile{}, false
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, 16385))
	if err != nil || len(raw) == 0 || len(raw) > 16384 {
		return PreflightResultFile{}, false
	}
	var res PreflightResultFile
	if err := json.Unmarshal(raw, &res); err != nil {
		return PreflightResultFile{}, false
	}
	return res, true
}

func writePreflightTermination(f PreflightFailure, termLogPath string, stderr io.Writer) {
	line := FormatPreflightFailure(f)
	if stderr != nil {
		_, _ = fmt.Fprintln(stderr, line)
	}
	if termLogPath != "" {
		_ = os.WriteFile(termLogPath, []byte(line+"\n"), 0o644)
	}
}

func writePassedMarker(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte("ok\n"), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func normalizePreflightClass(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case PreflightClassHardware:
		return PreflightClassHardware
	case PreflightClassComm:
		return PreflightClassComm
	case PreflightClassStorage:
		return PreflightClassStorage
	case PreflightClassConfig:
		return PreflightClassConfig
	case PreflightClassTimeout:
		return PreflightClassTimeout
	case PreflightClassCustom:
		return PreflightClassCustom
	default:
		return ""
	}
}

func sanitizeToken(raw string, maxLen int) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(raw) {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') ||
			r == '-' || r == '_' || r == '.' || r == ':' {
			b.WriteRune(r)
			if b.Len() >= maxLen {
				break
			}
		}
	}
	return b.String()
}

func sanitizeSuspects(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	out := make([]string, 0, min(len(raw), maxPreflightSuspects))
	seen := make(map[string]struct{}, maxPreflightSuspects)
	for _, item := range raw {
		s := sanitizeToken(item, 128)
		if s == "" || s == "-" {
			continue
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
		if len(out) >= maxPreflightSuspects {
			break
		}
	}
	return out
}

func sanitizeSingleLineSpace(raw string) string {
	var b strings.Builder
	b.Grow(len(raw))
	lastSpace := false
	for _, r := range strings.TrimSpace(raw) {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			if !lastSpace && b.Len() > 0 {
				b.WriteByte(' ')
				lastSpace = true
			}
			continue
		}
		b.WriteRune(r)
		lastSpace = false
	}
	return strings.TrimSpace(b.String())
}

type boundedTailBuffer struct {
	mu  sync.Mutex
	max int
	buf bytes.Buffer
}

func newBoundedTailBuffer(maxBytes int) *boundedTailBuffer {
	return &boundedTailBuffer{max: maxBytes}
}

func (b *boundedTailBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(p) >= b.max {
		b.buf.Reset()
		b.buf.Write(p[len(p)-b.max:])
		return len(p), nil
	}
	if b.buf.Len()+len(p) > b.max {
		overflow := b.buf.Len() + len(p) - b.max
		b.buf.Next(overflow)
	}
	b.buf.Write(p)
	return len(p), nil
}

func (b *boundedTailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
