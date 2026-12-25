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

// Package runtimehelper implements the zero-dependency pure-Go runtime helper
// injected into training pods: deterministic hostfile/SSH bootstrap, an
// in-process non-privileged SSH server (sshd), an OpenSSH-compatible SSH client,
// and an exec wrapper that runs sshd alongside the role workload inside the
// main worker container without requiring OpenSSH in user images.
package runtimehelper

import (
	"path"
	"strings"

	"github.com/scclabs/training/pkg/naming"
)

const (
	// RuntimeBinDir holds the injected static helper binary and ssh symlink.
	RuntimeBinDir = naming.PlatformRuntimePath + "/bin"

	// RuntimeBinaryName is the installed executable basename inside RuntimeBinDir.
	RuntimeBinaryName = "training-runtime"

	// RuntimeBinaryPath is the absolute path of the installed helper inside worker pods.
	RuntimeBinaryPath = RuntimeBinDir + "/" + RuntimeBinaryName

	// SSHClientBinaryPath is the symlink path exposing the pure-Go ssh client.
	SSHClientBinaryPath = RuntimeBinDir + "/ssh"

	// ContainerBinaryPath is the static helper binary path inside the runtime image.
	ContainerBinaryPath = "/" + RuntimeBinaryName

	// BootstrapConfigEnv carries the JSON-encoded BootstrapConfig to training-bootstrap.
	BootstrapConfigEnv = "TRAINING_BOOTSTRAP_CONFIG"

	// PreflightConfigPath is the JSON preflight config materialized by training-bootstrap.
	PreflightConfigPath = naming.PlatformRuntimePath + "/preflight.json"

	// PreflightPassedPath is created atomically once in-place preflight passes.
	PreflightPassedPath = naming.PlatformRuntimePath + "/preflight.passed"

	// PreflightResultPath is the structured JSON file custom preflight commands may write.
	PreflightResultPath = naming.PlatformRuntimePath + "/preflight-result.json"

	// PreflightResultEnv names the environment variable pointing to PreflightResultPath.
	PreflightResultEnv = "TRAINING_PREFLIGHT_RESULT_FILE"

	// PreflightFailPrefix prefixes single-line structured preflight failure termination messages.
	PreflightFailPrefix = "TRAINING_PREFLIGHT_FAIL v1 "

	// DefaultSSHPort is the default non-privileged SSH listening port.
	DefaultSSHPort int32 = 2222

	// AcceptEnvSpec is the narrow OpenSSH AcceptEnv allowlist written to sshd_config
	// and enforced identically by the pure-Go SSH server.
	AcceptEnvSpec = "OMPI_* PRTE_* PMIX_* PMI_* HYDRA_* I_MPI_* NCCL_* RCCL_* HCCL_* " +
		"CUDA_* NVIDIA_* ROCR_* ASCEND_* PET_* MASTER_* ROLE_* TASK_* RUN_* " +
		"RESTART_COUNT CHECKPOINT_DIR TRAINING_* PATH LD_LIBRARY_PATH"
)

var acceptEnvPatterns = strings.Fields(AcceptEnvSpec)

// BootstrapConfig describes the artifacts materialized by training-bootstrap.
type BootstrapConfig struct {
	RuntimeDir    string              `json:"runtimeDir"`
	BinDir        string              `json:"binDir,omitempty"`
	InstallBinary bool                `json:"installBinary,omitempty"`
	Hostfile      *HostfileBootstrap  `json:"hostfile,omitempty"`
	SSHClient     *SSHClientBootstrap `json:"sshClient,omitempty"`
	SSHServer     *SSHServerBootstrap `json:"sshServer,omitempty"`
	Preflight     *PreflightBootstrap `json:"preflight,omitempty"`
}

// PreflightStorageTarget describes one mount path verified by built-in storage preflight.
type PreflightStorageTarget struct {
	Path     string `json:"path"`
	ReadOnly bool   `json:"readOnly,omitempty"`
}

// PreflightBootstrap describes the in-place preflight configuration written to preflight.json.
type PreflightBootstrap struct {
	RoleName        string                   `json:"roleName,omitempty"`
	TimeoutSeconds  int32                    `json:"timeoutSeconds,omitempty"`
	CheckGPU        bool                     `json:"checkGPU,omitempty"`
	ExpectedGPUs    int32                    `json:"expectedGPUs,omitempty"`
	CheckRDMA       bool                     `json:"checkRDMA,omitempty"`
	MinRDMAPorts    int32                    `json:"minRDMAPorts,omitempty"`
	MinRDMARateGbps int32                    `json:"minRDMARateGbps,omitempty"`
	CheckStorage    bool                     `json:"checkStorage,omitempty"`
	CheckShm        bool                     `json:"checkShm,omitempty"`
	StorageTargets  []PreflightStorageTarget `json:"storageTargets,omitempty"`
	CustomCommand   []string                 `json:"customCommand,omitempty"`
	CustomArgs      []string                 `json:"customArgs,omitempty"`
	CustomScript    string                   `json:"customScript,omitempty"`
	ResultFilePath  string                   `json:"resultFilePath,omitempty"`
	PassedFilePath  string                   `json:"passedFilePath,omitempty"`
}

// HostfileBootstrap defines the deterministic hostfile and topology.json payload.
type HostfileBootstrap struct {
	JobSet    string         `json:"jobSet"`
	Subdomain string         `json:"subdomain,omitempty"`
	Format    string         `json:"format"`
	Roles     []HostfileRole `json:"roles"`
}

// HostfileRole captures one role's hostfile rendering inputs.
type HostfileRole struct {
	Name        string `json:"name"`
	Replicas    int32  `json:"replicas"`
	JobReplicas int32  `json:"jobReplicas,omitempty"`
	Slots       int32  `json:"slots"`
}

// SSHClientBootstrap describes client ssh_config rendering inputs.
type SSHClientBootstrap struct {
	Port            int32  `json:"port"`
	PrivateKeyPath  string `json:"privateKeyPath"`
	StagePrivateKey bool   `json:"stagePrivateKey,omitempty"`
	ConfigPath      string `json:"configPath"`
	HostKeyPath     string `json:"hostKeyPath,omitempty"`
	KnownHostsPath  string `json:"knownHostsPath,omitempty"`
}

// SSHServerBootstrap describes sshd_config rendering inputs.
type SSHServerBootstrap struct {
	Port               int32  `json:"port"`
	AuthorizedKeysPath string `json:"authorizedKeysPath"`
	HostKeyPath        string `json:"hostKeyPath,omitempty"`
	ConfigPath         string `json:"configPath"`
}

// IsAllowedSSHEnv reports whether name is permitted by the narrow AcceptEnv allowlist.
func IsAllowedSSHEnv(name string) bool {
	if name == "" {
		return false
	}
	for _, pat := range acceptEnvPatterns {
		if matched, err := path.Match(pat, name); err == nil && matched {
			return true
		}
	}
	return false
}

// PrependPath ensures dir is at the front of pathVal without duplicating it.
func PrependPath(pathVal, dir string) string {
	if dir == "" {
		return pathVal
	}
	if pathVal == "" {
		return dir
	}
	parts := strings.Split(pathVal, ":")
	out := make([]string, 0, len(parts)+1)
	out = append(out, dir)
	for _, p := range parts {
		if p != "" && p != dir {
			out = append(out, p)
		}
	}
	return strings.Join(out, ":")
}
