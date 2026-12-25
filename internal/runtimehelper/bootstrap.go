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
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/crypto/ssh"
)

type topologyDocument struct {
	JobSet string             `json:"jobSet"`
	Roles  []topologyRoleJSON `json:"roles"`
}

type topologyRoleJSON struct {
	Name     string   `json:"name"`
	Replicas int32    `json:"replicas"`
	Slots    int32    `json:"slots"`
	Hosts    []string `json:"hosts"`
}

// RunBootstrap materializes hostfile, topology.json, SSH configs, and optionally
// installs the static helper binary + ssh symlink into the shared runtime volume.
func RunBootstrap(cfg BootstrapConfig, selfExe string) error {
	runtimeDir := cfg.RuntimeDir
	if runtimeDir == "" {
		return fmt.Errorf("runtimeDir is required")
	}
	if err := os.MkdirAll(runtimeDir, 0o755); err != nil {
		return fmt.Errorf("create runtime dir %s: %w", runtimeDir, err)
	}

	if cfg.InstallBinary {
		binDir := cfg.BinDir
		if binDir == "" {
			binDir = filepath.Join(runtimeDir, "bin")
		}
		if err := installHelperBinary(selfExe, binDir); err != nil {
			return err
		}
	}
	if cfg.Hostfile != nil {
		if err := writeHostfiles(runtimeDir, cfg.Hostfile); err != nil {
			return err
		}
	}
	if cfg.SSHClient != nil {
		if err := writeSSHClientConfig(cfg.SSHClient); err != nil {
			return err
		}
	}
	if cfg.SSHServer != nil {
		if err := writeSSHServerConfig(cfg.SSHServer); err != nil {
			return err
		}
	}
	if cfg.Preflight != nil {
		if err := writePreflightConfig(runtimeDir, cfg.Preflight); err != nil {
			return err
		}
	}
	return nil
}

func writePreflightConfig(runtimeDir string, pf *PreflightBootstrap) error {
	raw, err := json.Marshal(pf)
	if err != nil {
		return fmt.Errorf("marshal preflight.json: %w", err)
	}
	raw = append(raw, '\n')
	dst := filepath.Join(runtimeDir, "preflight.json")
	if err := os.WriteFile(dst, raw, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", dst, err)
	}
	return nil
}

func installHelperBinary(selfExe, binDir string) error {
	if selfExe == "" {
		return fmt.Errorf("self executable path is required")
	}
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		return fmt.Errorf("create bin dir %s: %w", binDir, err)
	}
	dst := filepath.Join(binDir, RuntimeBinaryName)
	tmp := dst + ".tmp"

	srcFile, err := os.Open(selfExe)
	if err != nil {
		return fmt.Errorf("open helper binary %s: %w", selfExe, err)
	}
	defer func() { _ = srcFile.Close() }()

	dstFile, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
	if err != nil {
		return fmt.Errorf("create staged helper binary %s: %w", tmp, err)
	}
	if _, err := io.Copy(dstFile, srcFile); err != nil {
		_ = dstFile.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("copy helper binary: %w", err)
	}
	if err := dstFile.Close(); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("close staged helper binary: %w", err)
	}
	if err := os.Chmod(tmp, 0o755); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("chmod helper binary: %w", err)
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("install helper binary %s: %w", dst, err)
	}

	sshLink := filepath.Join(binDir, "ssh")
	_ = os.Remove(sshLink)
	if err := os.Symlink(RuntimeBinaryName, sshLink); err != nil {
		return fmt.Errorf("create ssh symlink %s: %w", sshLink, err)
	}
	return nil
}

func writeHostfiles(runtimeDir string, hf *HostfileBootstrap) error {
	format := hf.Format
	if format == "" {
		format = "OpenMPI"
	}

	var allLines strings.Builder
	var plainLines strings.Builder
	topo := topologyDocument{
		JobSet: hf.JobSet,
		Roles:  make([]topologyRoleJSON, 0, len(hf.Roles)),
	}

	subdomain := hf.Subdomain
	if subdomain == "" {
		subdomain = hf.JobSet
	}
	for _, role := range hf.Roles {
		var roleLines strings.Builder
		jobReps := max(role.JobReplicas, 1)
		hosts := make([]string, 0, int(jobReps)*int(role.Replicas))
		for j := range jobReps {
			for i := range role.Replicas {
				host := fmt.Sprintf("%s-%s-%d-%d.%s", hf.JobSet, role.Name, j, i, subdomain)
				hosts = append(hosts, host)
				switch format {
				case "Plain":
					line := host + "\n"
					roleLines.WriteString(line)
					allLines.WriteString(line)
				case "Both":
					line := fmt.Sprintf("%s slots=%d\n", host, role.Slots)
					roleLines.WriteString(line)
					allLines.WriteString(line)
					plainLines.WriteString(host + "\n")
				default:
					line := fmt.Sprintf("%s slots=%d\n", host, role.Slots)
					roleLines.WriteString(line)
					allLines.WriteString(line)
				}
			}
		}
		rolePath := filepath.Join(runtimeDir, "hostfile."+role.Name)
		if err := os.WriteFile(rolePath, []byte(roleLines.String()), 0o644); err != nil {
			return fmt.Errorf("write %s: %w", rolePath, err)
		}
		topo.Roles = append(topo.Roles, topologyRoleJSON{
			Name:     role.Name,
			Replicas: jobReps * role.Replicas,
			Slots:    role.Slots,
			Hosts:    hosts,
		})
	}

	if err := os.WriteFile(filepath.Join(runtimeDir, "hostfile"), []byte(allLines.String()), 0o644); err != nil {
		return fmt.Errorf("write hostfile: %w", err)
	}
	if format == "Both" {
		if err := os.WriteFile(filepath.Join(runtimeDir, "hostfile.plain"), []byte(plainLines.String()), 0o644); err != nil {
			return fmt.Errorf("write hostfile.plain: %w", err)
		}
	}
	rawTopo, err := json.Marshal(topo)
	if err != nil {
		return fmt.Errorf("marshal topology.json: %w", err)
	}
	rawTopo = append(rawTopo, '\n')
	if err := os.WriteFile(filepath.Join(runtimeDir, "topology.json"), rawTopo, 0o644); err != nil {
		return fmt.Errorf("write topology.json: %w", err)
	}
	return nil
}

func writeSSHClientConfig(cfg *SSHClientBootstrap) error {
	sshDir := filepath.Dir(cfg.ConfigPath)
	if err := os.MkdirAll(sshDir, 0o755); err != nil {
		return fmt.Errorf("create ssh config dir: %w", err)
	}
	port := cfg.Port
	if port < 1024 {
		port = DefaultSSHPort
	}
	knownHostsPath := cfg.KnownHostsPath
	if knownHostsPath == "" {
		knownHostsPath = filepath.Join(sshDir, "known_hosts")
	}
	strict := "no"
	userKnownHosts := "/dev/null"
	if cfg.HostKeyPath != "" {
		raw, err := os.ReadFile(cfg.HostKeyPath)
		if err == nil {
			signer, parseErr := ssh.ParsePrivateKey(raw)
			if parseErr != nil {
				return fmt.Errorf("parse host key %s: %w", cfg.HostKeyPath, parseErr)
			}
			line := fmt.Sprintf("[*]:%d %s\n", port,
				strings.TrimSpace(string(ssh.MarshalAuthorizedKey(signer.PublicKey()))))
			if err := os.WriteFile(knownHostsPath, []byte(line), 0o644); err != nil {
				return fmt.Errorf("write known_hosts %s: %w", knownHostsPath, err)
			}
			strict = strictHostKeyCheckingYes
			userKnownHosts = knownHostsPath
		} else if !os.IsNotExist(err) && !os.IsPermission(err) {
			return fmt.Errorf("read host key %s: %w", cfg.HostKeyPath, err)
		}
	}
	identityPath := cfg.PrivateKeyPath
	if cfg.StagePrivateKey && cfg.PrivateKeyPath != "" {
		if rawKey, err := os.ReadFile(cfg.PrivateKeyPath); err == nil {
			staged := filepath.Join(sshDir, filepath.Base(cfg.PrivateKeyPath))
			if err := os.WriteFile(staged, rawKey, 0o600); err != nil {
				return fmt.Errorf("stage ssh private key %s: %w", staged, err)
			}
			identityPath = staged
		}
	}
	content := fmt.Sprintf(
		"Host *\n  Port %d\n  IdentityFile %s\n  StrictHostKeyChecking %s\n  UserKnownHostsFile %s\n  LogLevel ERROR\n",
		port, identityPath, strict, userKnownHosts,
	)
	if err := os.WriteFile(cfg.ConfigPath, []byte(content), 0o644); err != nil {
		return fmt.Errorf("write ssh config %s: %w", cfg.ConfigPath, err)
	}
	return nil
}

func writeSSHServerConfig(cfg *SSHServerBootstrap) error {
	sshDir := filepath.Dir(cfg.ConfigPath)
	if err := os.MkdirAll(sshDir, 0o755); err != nil {
		return fmt.Errorf("create sshd config dir: %w", err)
	}
	port := cfg.Port
	if port < 1024 {
		port = DefaultSSHPort
	}
	hostKeyPath := cfg.HostKeyPath
	if hostKeyPath != "" {
		if _, err := os.Stat(hostKeyPath); err == nil {
			// Use the mounted Secret host key so every server pod shares the trust anchor.
		} else if os.IsNotExist(err) {
			hostKeyPath = ""
		} else {
			return fmt.Errorf("stat host key %s: %w", hostKeyPath, err)
		}
	}
	if hostKeyPath == "" {
		hostKeyPath = filepath.Join(sshDir, "ssh_host_ed25519_key")
		if _, err := os.Stat(hostKeyPath); os.IsNotExist(err) {
			privPEM, _, err := GenerateEd25519KeyPair()
			if err != nil {
				return fmt.Errorf("generate host key: %w", err)
			}
			if err := os.WriteFile(hostKeyPath, privPEM, 0o600); err != nil {
				return fmt.Errorf("write host key %s: %w", hostKeyPath, err)
			}
		}
	}
	content := fmt.Sprintf(
		"Port %d\nHostKey %s\nAuthorizedKeysFile %s\nPidFile %s\n"+
			"UsePAM no\nStrictModes no\nPasswordAuthentication no\nKbdInteractiveAuthentication no\n"+
			"PubkeyAuthentication yes\nPermitRootLogin prohibit-password\n"+
			"AcceptEnv %s\nSubsystem sftp internal-sftp\nLogLevel ERROR\n",
		port, hostKeyPath, cfg.AuthorizedKeysPath, filepath.Join(sshDir, "sshd.pid"), AcceptEnvSpec,
	)
	if err := os.WriteFile(cfg.ConfigPath, []byte(content), 0o644); err != nil {
		return fmt.Errorf("write sshd config %s: %w", cfg.ConfigPath, err)
	}
	return nil
}
