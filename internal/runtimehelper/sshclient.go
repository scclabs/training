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
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/user"
	"path"
	"strconv"
	"strings"
	"time"

	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"

	"github.com/scclabs/training/pkg/naming"
)

const (
	defaultSSHConfigPath     = naming.PlatformRuntimePath + "/ssh/config"
	defaultSSHKnownHostsPath = naming.PlatformRuntimePath + "/ssh/known_hosts"
	strictHostKeyCheckingYes = "yes"
)

type sshClientArgs struct {
	configFile     string
	port           int
	identityFiles  []string
	user           string
	cliUserFlag    bool
	connectTimeout int
	sendEnvs       []string
	noStdin        bool
	noCommand      bool
	quiet          bool
	printVersion   bool
	host           string
	origHost       string
	hostNameSet    bool
	remoteArgs     []string

	strictHostKeyChecking string
	strictSet             bool
	knownHostsFiles       []string
	knownHostsSet         bool
}

// RunSSHClient executes an OpenSSH-compatible pure-Go SSH client invocation
// and returns the process exit code (255 on transport/authentication failure).
func RunSSHClient(
	ctx context.Context,
	args []string,
	stdin io.Reader,
	stdout, stderr io.Writer,
) int {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}

	parsed, err := parseSSHClientArgs(args)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "ssh: %v\n", err)
		return 255
	}
	if parsed.printVersion {
		_, _ = fmt.Fprintln(stderr, "OpenSSH_9.6p1 TrainingRuntime")
		return 0
	}
	if parsed.host == "" {
		_, _ = fmt.Fprintln(stderr, "usage: ssh [options] [user@]hostname [command]")
		return 255
	}

	cfg, err := resolveSSHClientConfig(parsed)
	if err != nil {
		if !parsed.quiet {
			_, _ = fmt.Fprintf(stderr, "ssh: %v\n", err)
		}
		return 255
	}
	signers, err := loadClientSigners(cfg.identityFiles)
	if err != nil {
		if !parsed.quiet {
			_, _ = fmt.Fprintf(stderr, "ssh: %v\n", err)
		}
		return 255
	}

	hostKeyCallback, err := resolveHostKeyCallback(cfg)
	if err != nil {
		if !parsed.quiet {
			_, _ = fmt.Fprintf(stderr, "ssh: %v\n", err)
		}
		return 255
	}

	timeout := time.Duration(cfg.connectTimeout) * time.Second
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	clientCfg := &ssh.ClientConfig{
		User:            cfg.user,
		Auth:            []ssh.AuthMethod{ssh.PublicKeys(signers...)},
		HostKeyCallback: hostKeyCallback,
		Timeout:         timeout,
	}

	addr := net.JoinHostPort(cfg.host, strconv.Itoa(cfg.port))
	dialer := &net.Dialer{Timeout: timeout}
	rawConn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		if !parsed.quiet {
			_, _ = fmt.Fprintf(stderr, "ssh: connect to host %s port %d: %v\n", cfg.host, cfg.port, err)
		}
		return 255
	}
	sshConn, chans, reqs, err := handshakeSSHClientConn(ctx, rawConn, addr, clientCfg, timeout)
	if err != nil {
		if !parsed.quiet {
			_, _ = fmt.Fprintf(stderr, "ssh: handshake with %s failed: %v\n", addr, err)
		}
		return 255
	}
	client := ssh.NewClient(sshConn, chans, reqs)
	defer func() { _ = client.Close() }()

	if parsed.noCommand {
		waitCh := make(chan error, 1)
		go func() { waitCh <- client.Wait() }()
		select {
		case <-ctx.Done():
			return 0
		case <-waitCh:
			return 255
		}
	}

	return runSSHSession(ctx, client, parsed, cfg, stdin, stdout, stderr)
}

func runSSHSession(
	ctx context.Context,
	client *ssh.Client,
	parsed sshClientArgs,
	cfg sshClientArgs,
	stdin io.Reader,
	stdout, stderr io.Writer,
) int {
	session, err := client.NewSession()
	if err != nil {
		if !parsed.quiet {
			_, _ = fmt.Fprintf(stderr, "ssh: open session: %v\n", err)
		}
		return 255
	}
	defer func() { _ = session.Close() }()

	sendMatchedEnvs(session, cfg.sendEnvs)
	session.Stdout = stdout
	session.Stderr = stderr

	if !parsed.noStdin && stdin != nil {
		stdinPipe, pipeErr := session.StdinPipe()
		if pipeErr == nil {
			go func() {
				_, _ = io.Copy(stdinPipe, stdin)
				_ = stdinPipe.Close()
			}()
		}
	}

	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = session.Signal(ssh.SIGTERM)
			grace := time.NewTimer(5 * time.Second)
			defer grace.Stop()
			select {
			case <-done:
			case <-grace.C:
				_ = session.Close()
			}
		case <-done:
		}
	}()

	var runErr error
	if len(parsed.remoteArgs) > 0 {
		runErr = session.Run(strings.Join(parsed.remoteArgs, " "))
	} else {
		if runErr = session.Shell(); runErr == nil {
			runErr = session.Wait()
		}
	}
	close(done)

	if runErr == nil {
		return 0
	}
	if exitErr, ok := errors.AsType[*ssh.ExitError](runErr); ok {
		return exitErr.ExitStatus()
	}
	if _, ok := errors.AsType[*ssh.ExitMissingError](runErr); ok {
		return 255
	}
	if !parsed.quiet {
		_, _ = fmt.Fprintf(stderr, "ssh: %v\n", runErr)
	}
	return 255
}

func handshakeSSHClientConn(
	ctx context.Context,
	rawConn net.Conn,
	addr string,
	clientCfg *ssh.ClientConfig,
	timeout time.Duration,
) (ssh.Conn, <-chan ssh.NewChannel, <-chan *ssh.Request, error) {
	_ = rawConn.SetDeadline(time.Now().Add(timeout))
	hsDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = rawConn.Close()
		case <-hsDone:
		}
	}()
	sshConn, chans, reqs, err := ssh.NewClientConn(rawConn, addr, clientCfg)
	close(hsDone)
	if err != nil {
		_ = rawConn.Close()
		return nil, nil, nil, err
	}
	_ = rawConn.SetDeadline(time.Time{})
	return sshConn, chans, reqs, nil
}

func parseSSHClientArgs(args []string) (sshClientArgs, error) {
	var out sshClientArgs
	hostParsed := false
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			if !hostParsed {
				if i+1 < len(args) {
					out.host, out.user = splitUserHost(args[i+1], out.user, out.cliUserFlag)
					out.origHost = out.host
					out.remoteArgs = args[i+2:]
				}
			} else {
				out.remoteArgs = args[i+1:]
			}
			return out, nil
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			if !hostParsed {
				out.host, out.user = splitUserHost(arg, out.user, out.cliUserFlag)
				out.origHost = out.host
				hostParsed = true
				continue
			}
			out.remoteArgs = args[i:]
			return out, nil
		}
		if err := parseSSHFlagCluster(arg[1:], args, &i, &out); err != nil {
			return out, err
		}
	}
	return out, nil
}

func parseSSHFlagCluster(cluster string, args []string, idx *int, out *sshClientArgs) error {
	for j := 0; j < len(cluster); j++ {
		flag := cluster[j]
		if sshFlagTakesValue(flag) {
			val := cluster[j+1:]
			if val == "" {
				if *idx+1 >= len(args) {
					return fmt.Errorf("option -%c requires an argument", flag)
				}
				*idx++
				val = args[*idx]
			}
			if err := applySSHValueFlag(flag, val, out); err != nil {
				return err
			}
			return nil
		}
		switch flag {
		case 'n':
			out.noStdin = true
		case 'N':
			out.noCommand = true
		case 'q':
			out.quiet = true
		case 'V':
			out.printVersion = true
		case '1', '2', '4', '6', 'A', 'a', 'C', 'f', 'G', 'g', 'K', 'k', 'M', 's', 'T', 't', 'v', 'X', 'x', 'Y', 'y':
			// Accepted for OpenSSH/MPI/pdsh CLI compatibility.
		default:
			return fmt.Errorf("unknown option -%c", flag)
		}
	}
	return nil
}

func sshFlagTakesValue(flag byte) bool {
	switch flag {
	case 'B', 'b', 'c', 'D', 'E', 'e', 'F', 'I', 'i', 'J', 'L', 'l', 'm', 'O', 'o', 'P', 'p', 'Q', 'R', 'S', 'W', 'w':
		return true
	default:
		return false
	}
}

func applySSHValueFlag(flag byte, val string, out *sshClientArgs) error {
	switch flag {
	case 'F':
		out.configFile = val
	case 'p':
		p, err := strconv.Atoi(val)
		if err != nil || p < 1 || p > 65535 {
			return fmt.Errorf("invalid port %q", val)
		}
		out.port = p
	case 'i':
		out.identityFiles = append(out.identityFiles, val)
	case 'l':
		out.user = val
		out.cliUserFlag = true
	case 'o':
		// OpenSSH applies first-obtained-value-wins across -o and config directives.
		applySSHConfigOption(val, out, false)
	}
	return nil
}

func splitUserHost(raw, existingUser string, cliUserFlag bool) (host, userName string) {
	userName = existingUser
	if u, h, ok := strings.Cut(raw, "@"); ok {
		// -l overrides user@host, while user@host overrides -o User=...
		if !cliUserFlag || userName == "" {
			userName = u
		}
		return h, userName
	}
	return raw, userName
}

func resolveSSHClientConfig(cli sshClientArgs) (sshClientArgs, error) {
	cfg := cli
	if cfg.origHost == "" {
		cfg.origHost = cfg.host
	}
	explicitCfg := cli.configFile != ""
	cfgPath := cli.configFile
	if cfgPath == "" {
		cfgPath = os.Getenv("TRAINING_SSH_CONFIG")
	}
	if cfgPath == "" {
		if _, err := os.Stat(defaultSSHConfigPath); err == nil {
			cfgPath = defaultSSHConfigPath
		}
	}
	if cfgPath != "" && cfgPath != "none" {
		if err := applySSHConfigFile(cfgPath, &cfg); err != nil && explicitCfg {
			return cfg, err
		}
	}
	if cfg.port <= 0 {
		cfg.port = int(DefaultSSHPort)
	}
	if cfg.strictHostKeyChecking == "" {
		cfg.strictHostKeyChecking = strictHostKeyCheckingYes
	}
	if !cfg.knownHostsSet {
		cfg.knownHostsFiles = []string{defaultSSHKnownHostsPath}
	}
	if cfg.user == "" {
		if u, err := user.Current(); err == nil && u.Username != "" {
			cfg.user = u.Username
		} else if envUser := os.Getenv("USER"); envUser != "" {
			cfg.user = envUser
		} else {
			cfg.user = "root"
		}
	}
	return cfg, nil
}

func applySSHConfigFile(cfgPath string, cfg *sshClientArgs) error {
	f, err := os.Open(cfgPath)
	if err != nil {
		return fmt.Errorf("read config file %s: %w", cfgPath, err)
	}
	defer func() { _ = f.Close() }()

	matchTarget := cfg.origHost
	if matchTarget == "" {
		matchTarget = cfg.host
	}
	matchingHost := true
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, val := splitConfigDirective(line)
		if key == "" || val == "" {
			continue
		}
		if strings.EqualFold(key, "Host") {
			matchingHost = hostPatternsMatch(matchTarget, strings.Fields(val))
			continue
		}
		if !matchingHost {
			continue
		}
		applySSHConfigOption(key+"="+val, cfg, false)
	}
	return nil
}

func splitConfigDirective(line string) (string, string) {
	if eqIdx := strings.IndexByte(line, '='); eqIdx > 0 {
		spIdx := strings.IndexAny(line, " \t")
		if spIdx < 0 || eqIdx < spIdx {
			return strings.TrimSpace(line[:eqIdx]), strings.TrimSpace(line[eqIdx+1:])
		}
	}
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return "", ""
	}
	return fields[0], strings.TrimSpace(strings.TrimPrefix(line, fields[0]))
}

func hostPatternsMatch(host string, patterns []string) bool {
	matched := false
	for _, pat := range patterns {
		if strings.HasPrefix(pat, "!") {
			if ok, _ := path.Match(pat[1:], host); ok {
				return false
			}
			continue
		}
		if ok, _ := path.Match(pat, host); ok {
			matched = true
		}
	}
	return matched
}

func applySSHConfigOption(raw string, cfg *sshClientArgs, override bool) {
	key, val := splitConfigDirective(raw)
	val = strings.Trim(val, `"'`)
	if key == "" || val == "" {
		return
	}
	switch strings.ToLower(key) {
	case "port":
		if override || cfg.port == 0 {
			if p, err := strconv.Atoi(val); err == nil && p >= 1 && p <= 65535 {
				cfg.port = p
			}
		}
	case "identityfile":
		if override {
			cfg.identityFiles = append([]string{val}, cfg.identityFiles...)
		} else {
			cfg.identityFiles = append(cfg.identityFiles, val)
		}
	case "user":
		if override || cfg.user == "" {
			cfg.user = val
		}
	case "hostname":
		if override || !cfg.hostNameSet {
			cfg.host = val
			cfg.hostNameSet = true
		}
	case "connecttimeout":
		if override || cfg.connectTimeout == 0 {
			if sec, err := strconv.Atoi(val); err == nil && sec > 0 {
				cfg.connectTimeout = sec
			}
		}
	case "sendenv":
		cfg.sendEnvs = append(cfg.sendEnvs, strings.Fields(val)...)
	case "stricthostkeychecking":
		if override || !cfg.strictSet {
			cfg.strictHostKeyChecking = strings.ToLower(val)
			cfg.strictSet = true
		}
	case "userknownhostsfile":
		if override || !cfg.knownHostsSet {
			cfg.knownHostsFiles = strings.Fields(val)
			cfg.knownHostsSet = true
		}
	}
}

func resolveHostKeyCallback(cfg sshClientArgs) (ssh.HostKeyCallback, error) {
	acceptNew := false
	switch cfg.strictHostKeyChecking {
	case "no", "off":
		return ssh.InsecureIgnoreHostKey(), nil
	case "accept-new":
		acceptNew = true
	case strictHostKeyCheckingYes:
	default:
		return nil, fmt.Errorf("unsupported StrictHostKeyChecking value %q", cfg.strictHostKeyChecking)
	}
	files := make([]string, 0, len(cfg.knownHostsFiles))
	var existingFiles []string
	for _, f := range cfg.knownHostsFiles {
		if f == "" || f == "/dev/null" {
			continue
		}
		files = append(files, f)
		if st, err := os.Stat(f); err == nil && st.Size() > 0 {
			existingFiles = append(existingFiles, f)
		}
	}
	if acceptNew {
		if len(existingFiles) == 0 {
			return ssh.InsecureIgnoreHostKey(), nil
		}
		cb, err := knownhosts.New(existingFiles...)
		if err != nil {
			return nil, fmt.Errorf("load known_hosts: %w", err)
		}
		return func(hostname string, remote net.Addr, key ssh.PublicKey) error {
			err := cb(hostname, remote, key)
			if ke, ok := errors.AsType[*knownhosts.KeyError](err); ok && len(ke.Want) == 0 {
				return nil
			}
			return err
		}, nil
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("StrictHostKeyChecking=yes requires UserKnownHostsFile")
	}
	cb, err := knownhosts.New(files...)
	if err != nil {
		return nil, fmt.Errorf("load known_hosts: %w", err)
	}
	return cb, nil
}

func loadClientSigners(paths []string) ([]ssh.Signer, error) {
	if len(paths) == 0 {
		return nil, fmt.Errorf("no identity file configured")
	}
	var signers []ssh.Signer
	var lastErr error
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			lastErr = err
			continue
		}
		signer, err := ssh.ParsePrivateKey(raw)
		if err != nil {
			lastErr = err
			continue
		}
		signers = append(signers, signer)
	}
	if len(signers) == 0 {
		if lastErr != nil {
			return nil, fmt.Errorf("load identity key: %w", lastErr)
		}
		return nil, fmt.Errorf("no usable SSH private key found")
	}
	return signers, nil
}

func sendMatchedEnvs(session *ssh.Session, patterns []string) {
	if len(patterns) == 0 {
		return
	}
	for _, entry := range os.Environ() {
		k, v, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		for _, pat := range patterns {
			if matched, err := path.Match(pat, k); err == nil && matched {
				_ = session.Setenv(k, v)
				break
			}
		}
	}
}
