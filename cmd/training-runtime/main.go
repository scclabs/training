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

// Command training-runtime is a zero-dependency pure-Go helper binary injected
// into training pods for deterministic bootstrap, non-privileged in-process sshd,
// and an OpenSSH-compatible ssh client (dispatched via argv0="ssh" or subcommand).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"syscall"

	"github.com/scclabs/training/internal/runtimehelper"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	if filepath.Base(os.Args[0]) == "ssh" {
		os.Exit(runtimehelper.RunSSHClient(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
	}
	if len(os.Args) < 2 {
		_, _ = fmt.Fprintln(os.Stderr, "usage: training-runtime <bootstrap|sshd|run-with-sshd|ssh> [args...]")
		os.Exit(2)
	}

	subcmd := os.Args[1]
	args := os.Args[2:]
	switch subcmd {
	case "ssh":
		os.Exit(runtimehelper.RunSSHClient(ctx, args, os.Stdin, os.Stdout, os.Stderr))
	case "bootstrap":
		if err := runBootstrapCmd(); err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "training-runtime bootstrap: %v\n", err)
			os.Exit(1)
		}
	case "sshd":
		cfg, err := parseSSHDFlags("sshd", args)
		if err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "training-runtime sshd: %v\n", err)
			os.Exit(2)
		}
		if err := runtimehelper.RunSSHD(ctx, cfg); err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "training-runtime sshd: %v\n", err)
			os.Exit(1)
		}
	case "run-with-sshd":
		flagArgs, cmdArgs := splitDoubleDash(args)
		cfg, err := parseSSHDFlags("run-with-sshd", flagArgs)
		if err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "training-runtime run-with-sshd: %v\n", err)
			os.Exit(2)
		}
		os.Exit(runtimehelper.RunWithSSHD(ctx, cfg, cmdArgs, os.Stdin, os.Stdout, os.Stderr))
	default:
		_, _ = fmt.Fprintf(os.Stderr, "training-runtime: unknown subcommand %q\n", subcmd)
		os.Exit(2)
	}
}

func runBootstrapCmd() error {
	raw := os.Getenv(runtimehelper.BootstrapConfigEnv)
	if raw == "" {
		return fmt.Errorf("%s environment variable is empty", runtimehelper.BootstrapConfigEnv)
	}
	var cfg runtimehelper.BootstrapConfig
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		return fmt.Errorf("parse %s: %w", runtimehelper.BootstrapConfigEnv, err)
	}
	selfExe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("resolve executable path: %w", err)
	}
	return runtimehelper.RunBootstrap(cfg, selfExe)
}

func parseSSHDFlags(name string, args []string) (runtimehelper.SSHDConfig, error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	var port int
	var authKeys, hostKey, binDir string
	fs.IntVar(&port, "port", int(runtimehelper.DefaultSSHPort), "TCP port to listen on")
	fs.StringVar(&authKeys, "authorized-keys", "", "Path to authorized_keys file")
	fs.StringVar(&hostKey, "host-key", "", "Optional path to SSH host private key")
	fs.StringVar(&binDir, "bin-dir", runtimehelper.RuntimeBinDir, "Runtime bin directory to prepend to PATH")
	if err := fs.Parse(args); err != nil {
		return runtimehelper.SSHDConfig{}, err
	}
	return runtimehelper.SSHDConfig{
		Port:               int32(port),
		AuthorizedKeysPath: authKeys,
		HostKeyPath:        hostKey,
		BinDir:             binDir,
		ErrOut:             os.Stderr,
	}, nil
}

func splitDoubleDash(args []string) ([]string, []string) {
	if idx := slices.Index(args, "--"); idx >= 0 {
		return args[:idx], args[idx+1:]
	}
	return args, nil
}
