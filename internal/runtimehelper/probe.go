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
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"syscall"
	"time"
)

// ProbeConfig specifies zero-shell composite startup probe conditions evaluated by
// `training-runtime probe` (preflight pass marker + optional TCP / HTTP / Exec checks).
type ProbeConfig struct {
	RequireFile string
	PassIfFile  string
	TCPPorts    []int
	HTTPURL     string
	ExecArgs    []string
	Timeout     time.Duration
}

// RunProbe verifies every configured condition in cfg, returning 0 on success and 1 on failure.
func RunProbe(ctx context.Context, cfg ProbeConfig, stderr io.Writer) int {
	if stderr == nil {
		stderr = os.Stderr
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 4 * time.Second
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if cfg.RequireFile != "" {
		if _, err := os.Stat(cfg.RequireFile); err != nil {
			_, _ = fmt.Fprintf(stderr, "probe: required file %s not ready: %v\n", cfg.RequireFile, err)
			return 1
		}
	}

	if cfg.PassIfFile != "" {
		if _, err := os.Stat(cfg.PassIfFile); err == nil {
			return 0
		}
	}

	for _, port := range cfg.TCPPorts {
		if port <= 0 {
			continue
		}
		var dialer net.Dialer
		conn, err := dialer.DialContext(probeCtx, "tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "probe: tcp 127.0.0.1:%d failed: %v\n", port, err)
			return 1
		}
		_ = conn.Close()
	}

	if cfg.HTTPURL != "" {
		req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, cfg.HTTPURL, nil)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "probe: invalid http url %q: %v\n", cfg.HTTPURL, err)
			return 1
		}
		hc := &http.Client{
			Timeout: timeout,
			// Match kubelet HTTPGetAction: accept 200-399 directly without following redirects off-host.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
			Transport: &http.Transport{
				// Match kubelet HTTPGetAction localhost probe behavior for self-signed HTTPS endpoints.
				TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // localhost probe
			},
		}
		resp, err := hc.Do(req)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "probe: http %s failed: %v\n", cfg.HTTPURL, err)
			return 1
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 400 {
			_, _ = fmt.Fprintf(stderr, "probe: http %s returned status %d\n", cfg.HTTPURL, resp.StatusCode)
			return 1
		}
	}

	if len(cfg.ExecArgs) > 0 {
		cmd := exec.CommandContext(probeCtx, cfg.ExecArgs[0], cfg.ExecArgs[1:]...)
		cmd.Stderr = stderr
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		cmd.Cancel = func() error {
			if cmd.Process != nil {
				return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			}
			return nil
		}
		cmd.WaitDelay = time.Second
		if err := cmd.Run(); err != nil && (!errors.Is(err, exec.ErrWaitDelay) || probeCtx.Err() != nil) {
			rc := int(exitCodeFromError(err))
			if rc == 0 {
				return 1
			}
			return rc
		}
	}

	return 0
}
