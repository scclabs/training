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
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"time"
)

// RunWithSSHD starts the pure-Go SSH server in-process on cfg.Port, ensures
// cfg.BinDir is on PATH, executes cmdArgs as a child process while forwarding
// termination signals, and returns the child's exit code.
func RunWithSSHD(
	ctx context.Context,
	cfg SSHDConfig,
	cmdArgs []string,
	stdin io.Reader,
	stdout, stderr io.Writer,
) int {
	if stderr == nil {
		stderr = os.Stderr
	}
	if len(cmdArgs) == 0 {
		_, _ = fmt.Fprintln(stderr, "training-runtime: run-with-sshd requires a target command after --")
		return 2
	}
	if cfg.BinDir != "" {
		_ = os.Setenv("PATH", PrependPath(os.Getenv("PATH"), cfg.BinDir))
	}

	// Keep sshd alive independently of the initial SIGTERM so SSH-launched workers
	// can flush checkpoints within terminationGracePeriodSeconds until main exits.
	sshdCtx, cancelSSHD := context.WithCancel(context.Background())
	defer cancelSSHD()
	srv, err := StartSSHD(sshdCtx, cfg)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "training-runtime: failed to start sshd: %v\n", err)
		return 1
	}
	defer func() { _ = srv.Close() }()

	return execWithSignalForwarding(ctx, cmdArgs, stdin, stdout, stderr)
}

func execWithSignalForwarding(
	ctx context.Context,
	cmdArgs []string,
	stdin io.Reader,
	stdout, stderr io.Writer,
) int {
	cmd := exec.Command(cmdArgs[0], cmdArgs[1:]...)
	cmd.Stdin = stdin
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	cmd.Env = os.Environ()

	if err := cmd.Start(); err != nil {
		_, _ = fmt.Fprintf(stderr, "training-runtime: failed to exec %s: %v\n", cmdArgs[0], err)
		return 127
	}

	sigCh := make(chan os.Signal, 4)
	signal.Notify(sigCh,
		syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP,
		syscall.SIGQUIT, syscall.SIGUSR1, syscall.SIGUSR2,
	)
	done := make(chan struct{})
	go func() {
		defer signal.Stop(sigCh)
		osSigSeen := false
		skipNextTerm := false
		ctxDone := ctx.Done()
		for {
			select {
			case sig := <-sigCh:
				osSigSeen = true
				// If ctx.Done() just emitted a synthetic SIGTERM before this same OS signal
				// reached sigCh, suppress only that single duplicate delivery.
				if skipNextTerm && (sig == syscall.SIGTERM || sig == syscall.SIGINT) {
					skipNextTerm = false
					continue
				}
				skipNextTerm = false
				if cmd.Process != nil {
					_ = cmd.Process.Signal(sig)
				}
			case <-ctxDone:
				ctxDone = nil
				if osSigSeen {
					continue
				}
				// Wait briefly for sigCh when ctx was canceled via signal.NotifyContext so
				// the exact OS signal (e.g. SIGINT vs SIGTERM) is forwarded once.
				timer := time.NewTimer(10 * time.Millisecond)
				select {
				case sig := <-sigCh:
					timer.Stop()
					osSigSeen = true
					if cmd.Process != nil {
						_ = cmd.Process.Signal(sig)
					}
				case <-timer.C:
					skipNextTerm = true
					if cmd.Process != nil {
						_ = cmd.Process.Signal(syscall.SIGTERM)
					}
				case <-done:
					timer.Stop()
					return
				}
			case <-done:
				return
			}
		}
	}()

	waitErr := cmd.Wait()
	close(done)
	return int(exitCodeFromError(waitErr))
}
