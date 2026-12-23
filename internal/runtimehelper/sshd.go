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

	srv.wg.Go(func() {
		for {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				if srvCtx.Err() != nil || errors.Is(acceptErr, net.ErrClosed) {
					return
				}
				continue
			}
			srv.wg.Go(func() {
				handleSSHConn(srvCtx, conn, serverCfg, cfg.BinDir, cfg.BaseEnv, errOut)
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
	rest := bytes.TrimSpace(raw)
	for len(rest) > 0 {
		pub, _, _, remaining, parseErr := ssh.ParseAuthorizedKey(rest)
		if parseErr != nil {
			return nil, fmt.Errorf("parse authorized_keys %s: %w", path, parseErr)
		}
		keys = append(keys, pub.Marshal())
		rest = bytes.TrimSpace(remaining)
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

	for newChan := range chans {
		if newChan.ChannelType() != "session" {
			_ = newChan.Reject(ssh.UnknownChannelType, "only session channels are supported")
			continue
		}
		ch, chReqs, acceptErr := newChan.Accept()
		if acceptErr != nil {
			continue
		}
		go handleSSHSession(connCtx, ch, chReqs, binDir, baseEnv, errOut)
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
	ch ssh.Channel,
	reqs <-chan *ssh.Request,
	binDir string,
	baseEnv []string,
	errOut io.Writer,
) {
	sessionEnv := make(map[string]string)
	var cmdMu sync.Mutex
	var runningCmd *exec.Cmd
	started := false

	for req := range reqs {
		switch req.Type {
		case "env":
			var p envRequestPayload
			if err := ssh.Unmarshal(req.Payload, &p); err != nil {
				replyIfWanted(req, false)
				continue
			}
			if !IsAllowedSSHEnv(p.Name) || strings.ContainsRune(p.Value, '\x00') {
				replyIfWanted(req, false)
				continue
			}
			sessionEnv[p.Name] = p.Value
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
			cmd, ioWg, startErr := startSessionCommand(ch, p.Command, baseEnv, sessionEnv, binDir)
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
			go waitSessionCommand(connCtx, ch, cmd, ioWg, &cmdMu, &runningCmd)

		case "shell":
			if started {
				replyIfWanted(req, false)
				continue
			}
			started = true
			cmd, ioWg, startErr := startSessionCommand(ch, "", baseEnv, sessionEnv, binDir)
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
			go waitSessionCommand(connCtx, ch, cmd, ioWg, &cmdMu, &runningCmd)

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
) (*exec.Cmd, *sync.WaitGroup, error) {
	cmd := buildShellOrExecCmd(command)
	if baseEnv == nil {
		baseEnv = os.Environ()
	}
	cmd.Env = mergeSessionEnv(baseEnv, sessionEnv, binDir)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		return nil, nil, err
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, nil, err
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		return nil, nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, nil, err
	}

	// Copy SSH channel stdin to child stdin and propagate EOF without waiting on exit.
	go func() {
		_, _ = io.Copy(stdinPipe, ch)
		_ = stdinPipe.Close()
	}()

	var ioWg sync.WaitGroup
	ioWg.Add(2)
	go func() {
		defer ioWg.Done()
		_, _ = io.Copy(ch, stdoutPipe)
	}()
	go func() {
		defer ioWg.Done()
		_, _ = io.Copy(ch.Stderr(), stderrPipe)
	}()

	return cmd, &ioWg, nil
}

func waitSessionCommand(
	connCtx context.Context,
	ch ssh.Channel,
	cmd *exec.Cmd,
	ioWg *sync.WaitGroup,
	cmdMu *sync.Mutex,
	runningCmd **exec.Cmd,
) {
	done := make(chan struct{})
	go func() {
		select {
		case <-connCtx.Done():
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

	// Always drain stdout/stderr pipes before cmd.Wait() per os/exec contract.
	ioWg.Wait()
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
	if err == nil {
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
