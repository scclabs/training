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
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/crypto/ssh"
)

const (
	maxSSHConns           = 128
	maxSSHSessionsPerConn = 64
	maxSSHEnvVars         = 256
	maxSSHEnvBytes        = 32768
)

// SSHDConfig configures the in-process pure-Go SSH server.
type SSHDConfig struct {
	Port               int32
	ListenAddr         string
	AuthorizedKeysPath string
	HostKeyPath        string
	BinDir             string
	BaseEnv            []string
	ErrOut             io.Writer
}

// SSHDServer is a running non-privileged pure-Go SSH server.
type SSHDServer struct {
	listener net.Listener
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

// Addr returns the bound network address of the SSH server.
func (s *SSHDServer) Addr() net.Addr {
	return s.listener.Addr()
}

// Close stops accepting new connections and waits for the accept loop to exit.
func (s *SSHDServer) Close() error {
	s.cancel()
	err := s.listener.Close()
	s.wg.Wait()
	return err
}

// RunSSHD starts the SSH server and blocks until ctx is canceled.
func RunSSHD(ctx context.Context, cfg SSHDConfig) error {
	srv, err := StartSSHD(ctx, cfg)
	if err != nil {
		return err
	}
	<-ctx.Done()
	_ = srv.Close()
	return nil
}

// StartSSHD binds the TCP listener and begins serving SSH sessions in the background.
func StartSSHD(ctx context.Context, cfg SSHDConfig) (*SSHDServer, error) {
	authorizedKeys, err := loadAuthorizedKeys(cfg.AuthorizedKeysPath)
	if err != nil {
		return nil, err
	}
	hostSigner, err := loadOrGenerateHostSigner(cfg.HostKeyPath)
	if err != nil {
		return nil, err
	}

	serverCfg := &ssh.ServerConfig{
		PublicKeyCallback: func(_ ssh.ConnMetadata, key ssh.PublicKey) (*ssh.Permissions, error) {
			incoming := key.Marshal()
			for _, allowed := range authorizedKeys {
				if len(incoming) == len(allowed) && subtle.ConstantTimeCompare(incoming, allowed) == 1 {
					return &ssh.Permissions{}, nil
				}
			}
			return nil, fmt.Errorf("unauthorized public key")
		},
	}
	serverCfg.AddHostKey(hostSigner)

	listenAddr := cfg.ListenAddr
	if listenAddr == "" {
		port := cfg.Port
		if port < 1024 {
			port = DefaultSSHPort
		}
		listenAddr = fmt.Sprintf(":%d", port)
	}
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, fmt.Errorf("listen sshd on %s: %w", listenAddr, err)
	}

	srvCtx, cancel := context.WithCancel(ctx)
	srv := &SSHDServer{
		listener: ln,
		cancel:   cancel,
	}
	errOut := cfg.ErrOut
	if errOut == nil {
		errOut = os.Stderr
	}

	connSem := make(chan struct{}, maxSSHConns)
	srv.wg.Go(func() {
		backoff := 5 * time.Millisecond
		for {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				if srvCtx.Err() != nil || errors.Is(acceptErr, net.ErrClosed) {
					return
				}
				timer := time.NewTimer(backoff)
				select {
				case <-srvCtx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
				backoff = min(backoff*2, time.Second)
				continue
			}
			backoff = 5 * time.Millisecond
			select {
			case connSem <- struct{}{}:
			default:
				_ = conn.Close()
				continue
			}
			srv.wg.Go(func() {
				defer func() { <-connSem }()
				handleSSHConn(srvCtx, &srv.wg, conn, serverCfg, cfg.BinDir, cfg.BaseEnv, errOut)
			})
		}
	})

	return srv, nil
}

func loadAuthorizedKeys(path string) ([][]byte, error) {
	if path == "" {
		return nil, fmt.Errorf("authorized_keys path is required")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read authorized_keys %s: %w", path, err)
	}
	var keys [][]byte
	for rawLine := range bytes.SplitSeq(raw, []byte{'\n'}) {
		line := bytes.TrimSpace(rawLine)
		if len(line) == 0 || line[0] == '#' {
			continue
		}
		pub, _, _, _, parseErr := ssh.ParseAuthorizedKey(line)
		if parseErr != nil {
			return nil, fmt.Errorf("parse authorized_keys %s: %w", path, parseErr)
		}
		keys = append(keys, pub.Marshal())
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("authorized_keys %s contains no public keys", path)
	}
	return keys, nil
}

func loadOrGenerateHostSigner(hostKeyPath string) (ssh.Signer, error) {
	if hostKeyPath != "" {
		raw, err := os.ReadFile(hostKeyPath)
		if err == nil {
			signer, parseErr := ssh.ParsePrivateKey(raw)
			if parseErr != nil {
				return nil, fmt.Errorf("parse host key %s: %w", hostKeyPath, parseErr)
			}
			return signer, nil
		}
		if !os.IsNotExist(err) {
			return nil, fmt.Errorf("read host key %s: %w", hostKeyPath, err)
		}
	}
	return GenerateEd25519Signer()
}

func handleSSHConn(
	parentCtx context.Context,
	wg *sync.WaitGroup,
	netConn net.Conn,
	serverCfg *ssh.ServerConfig,
	binDir string,
	baseEnv []string,
	errOut io.Writer,
) {
	_ = netConn.SetDeadline(time.Now().Add(15 * time.Second))
	hsDone := make(chan struct{})
	go func() {
		select {
		case <-parentCtx.Done():
			_ = netConn.Close()
		case <-hsDone:
		}
	}()
	sshConn, chans, reqs, err := ssh.NewServerConn(netConn, serverCfg)
	close(hsDone)
	if err != nil {
		_ = netConn.Close()
		return
	}
	_ = netConn.SetDeadline(time.Time{})
	defer func() { _ = sshConn.Close() }()

	connCtx, cancel := context.WithCancel(parentCtx)
	defer cancel()

	go func() {
		<-connCtx.Done()
		_ = sshConn.Close()
	}()
	go ssh.DiscardRequests(reqs)
	go func() {
		_ = sshConn.Wait()
		cancel()
	}()

	sessSem := make(chan struct{}, maxSSHSessionsPerConn)
	for newChan := range chans {
		if newChan.ChannelType() != "session" {
			_ = newChan.Reject(ssh.UnknownChannelType, "only session channels are supported")
			continue
		}
		select {
		case sessSem <- struct{}{}:
		default:
			_ = newChan.Reject(ssh.ResourceShortage, "too many concurrent sessions")
			continue
		}
		ch, chReqs, acceptErr := newChan.Accept()
		if acceptErr != nil {
			<-sessSem
			continue
		}
		wg.Go(func() {
			defer func() { <-sessSem }()
			handleSSHSession(connCtx, wg, ch, chReqs, binDir, baseEnv, errOut)
		})
	}
}

type execRequestPayload struct {
	Command string
}

type envRequestPayload struct {
	Name  string
	Value string
}

type signalRequestPayload struct {
	Signal string
}

type exitStatusPayload struct {
	Status uint32
}

func handleSSHSession(
	connCtx context.Context,
	wg *sync.WaitGroup,
	ch ssh.Channel,
	reqs <-chan *ssh.Request,
	binDir string,
	baseEnv []string,
	errOut io.Writer,
) {
	sessCtx, sessCancel := context.WithCancel(connCtx)
	defer sessCancel()

	sessionEnv := make(map[string]string)
	envBytes := 0
	var cmdMu sync.Mutex
	var runningCmd *exec.Cmd
	started := false

	for req := range reqs {
		switch req.Type {
		case "env":
			if started {
				replyIfWanted(req, false)
				continue
			}
			var p envRequestPayload
			if err := ssh.Unmarshal(req.Payload, &p); err != nil {
				replyIfWanted(req, false)
				continue
			}
			if !IsAllowedSSHEnv(p.Name) ||
				strings.ContainsAny(p.Name, "\x00=") ||
				strings.ContainsRune(p.Value, '\x00') {
				replyIfWanted(req, false)
				continue
			}
			prevVal, exists := sessionEnv[p.Name]
			delta := len(p.Value) - len(prevVal)
			if !exists {
				if len(sessionEnv) >= maxSSHEnvVars {
					replyIfWanted(req, false)
					continue
				}
				delta += len(p.Name)
			}
			if envBytes+delta > maxSSHEnvBytes {
				replyIfWanted(req, false)
				continue
			}
			sessionEnv[p.Name] = p.Value
			envBytes += delta
			replyIfWanted(req, true)

		case "exec":
			if started {
				replyIfWanted(req, false)
				continue
			}
			var p execRequestPayload
			if err := ssh.Unmarshal(req.Payload, &p); err != nil {
				replyIfWanted(req, false)
				continue
			}
			started = true
			cmd, startErr := startSessionCommand(ch, p.Command, baseEnv, sessionEnv, binDir)
			if startErr != nil {
				_, _ = fmt.Fprintf(errOut, "training-sshd: start exec failed: %v\n", startErr)
				replyIfWanted(req, false)
				_ = ch.Close()
				return
			}
			cmdMu.Lock()
			runningCmd = cmd
			cmdMu.Unlock()
			replyIfWanted(req, true)
			wg.Go(func() {
				waitSessionCommand(sessCtx, ch, cmd, &cmdMu, &runningCmd)
			})

		case "shell":
			if started {
				replyIfWanted(req, false)
				continue
			}
			started = true
			cmd, startErr := startSessionCommand(ch, "", baseEnv, sessionEnv, binDir)
			if startErr != nil {
				_, _ = fmt.Fprintf(errOut, "training-sshd: start shell failed: %v\n", startErr)
				replyIfWanted(req, false)
				_ = ch.Close()
				return
			}
			cmdMu.Lock()
			runningCmd = cmd
			cmdMu.Unlock()
			replyIfWanted(req, true)
			wg.Go(func() {
				waitSessionCommand(sessCtx, ch, cmd, &cmdMu, &runningCmd)
			})

		case "signal":
			var p signalRequestPayload
			if err := ssh.Unmarshal(req.Payload, &p); err != nil {
				replyIfWanted(req, false)
				continue
			}
			sig := parseSSHSignal(p.Signal)
			cmdMu.Lock()
			if runningCmd != nil && runningCmd.Process != nil && sig != 0 {
				_ = syscall.Kill(-runningCmd.Process.Pid, sig)
			}
			cmdMu.Unlock()
			replyIfWanted(req, sig != 0)

		default:
			replyIfWanted(req, false)
		}
	}
	if !started {
		_ = ch.Close()
	}
}

func startSessionCommand(
	ch ssh.Channel,
	command string,
	baseEnv []string,
	sessionEnv map[string]string,
	binDir string,
) (*exec.Cmd, error) {
	cmd := buildShellOrExecCmd(command)
	if baseEnv == nil {
		baseEnv = os.Environ()
	}
	cmd.Env = mergeSessionEnv(baseEnv, sessionEnv, binDir)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// Assign channel directly and bound pipe drain via WaitDelay so setsid background
	// grandchildren never cause permanent zombie, goroutine, or pipe FD leaks.
	cmd.Stdout = ch
	cmd.Stderr = ch.Stderr()
	cmd.WaitDelay = 3 * time.Second

	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		_ = stdinPipe.Close()
		return nil, err
	}

	// Copy SSH channel stdin to child stdin and propagate EOF without waiting on exit.
	go func() {
		_, _ = io.Copy(stdinPipe, ch)
		_ = stdinPipe.Close()
	}()

	return cmd, nil
}

func waitSessionCommand(
	sessCtx context.Context,
	ch ssh.Channel,
	cmd *exec.Cmd,
	cmdMu *sync.Mutex,
	runningCmd **exec.Cmd,
) {
	done := make(chan struct{})
	go func() {
		select {
		case <-sessCtx.Done():
			cmdMu.Lock()
			c := *runningCmd
			if c != nil && c.Process != nil {
				_ = syscall.Kill(-c.Process.Pid, syscall.SIGTERM)
			}
			cmdMu.Unlock()
			timer := time.NewTimer(2 * time.Second)
			defer timer.Stop()
			select {
			case <-done:
			case <-timer.C:
				cmdMu.Lock()
				c = *runningCmd
				if c != nil && c.Process != nil {
					_ = syscall.Kill(-c.Process.Pid, syscall.SIGKILL)
				}
				cmdMu.Unlock()
			}
		case <-done:
		}
	}()

	waitErr := cmd.Wait()
	cmdMu.Lock()
	*runningCmd = nil
	cmdMu.Unlock()
	close(done)

	status := exitCodeFromError(waitErr)
	_, _ = ch.SendRequest("exit-status", false, ssh.Marshal(exitStatusPayload{Status: status}))
	_ = ch.CloseWrite()
	_ = ch.Close()
}

func buildShellOrExecCmd(command string) *exec.Cmd {
	if _, err := os.Stat("/bin/sh"); err == nil {
		if command == "" {
			return exec.Command("/bin/sh")
		}
		return exec.Command("/bin/sh", "-c", command)
	}
	argv := splitCommandWords(command)
	if len(argv) == 0 {
		return exec.Command("/bin/sh")
	}
	return exec.Command(argv[0], argv[1:]...)
}

func mergeSessionEnv(base []string, overrides map[string]string, binDir string) []string {
	envMap := make(map[string]string, len(base)+len(overrides)+1)
	order := make([]string, 0, len(base)+len(overrides)+1)
	for _, entry := range base {
		k, v, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if _, exists := envMap[k]; !exists {
			order = append(order, k)
		}
		envMap[k] = v
	}
	for k, v := range overrides {
		if _, exists := envMap[k]; !exists {
			order = append(order, k)
		}
		envMap[k] = v
	}
	if binDir != "" {
		if _, exists := envMap["PATH"]; !exists {
			order = append(order, "PATH")
		}
		envMap["PATH"] = PrependPath(envMap["PATH"], binDir)
	}
	out := make([]string, 0, len(order))
	for _, k := range order {
		out = append(out, k+"="+envMap[k])
	}
	return out
}

func exitCodeFromError(err error) uint32 {
	if err == nil || errors.Is(err, exec.ErrWaitDelay) {
		return 0
	}
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
		if code := exitErr.ExitCode(); code >= 0 {
			return uint32(code)
		}
		if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			return uint32(128 + int(ws.Signal()))
		}
	}
	return 1
}

func parseSSHSignal(name string) syscall.Signal {
	switch strings.TrimPrefix(strings.ToUpper(name), "SIG") {
	case "HUP":
		return syscall.SIGHUP
	case "INT":
		return syscall.SIGINT
	case "KILL":
		return syscall.SIGKILL
	case "TERM":
		return syscall.SIGTERM
	case "USR1":
		return syscall.SIGUSR1
	case "USR2":
		return syscall.SIGUSR2
	case "QUIT":
		return syscall.SIGQUIT
	default:
		return 0
	}
}

func replyIfWanted(req *ssh.Request, ok bool) {
	if req.WantReply {
		_ = req.Reply(ok, nil)
	}
}

func splitCommandWords(s string) []string {
	var args []string
	var cur strings.Builder
	var quote byte
	inWord := false
	for i := range len(s) {
		c := s[i]
		if quote != 0 {
			if c == quote {
				quote = 0
				continue
			}
			cur.WriteByte(c)
			continue
		}
		switch c {
		case '\'', '"':
			quote = c
			inWord = true
		case ' ', '\t', '\n', '\r':
			if inWord {
				args = append(args, cur.String())
				cur.Reset()
				inWord = false
			}
		default:
			cur.WriteByte(c)
			inWord = true
		}
	}
	if inWord {
		args = append(args, cur.String())
	}
	return args
}
