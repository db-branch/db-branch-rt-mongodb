package main

import (
	"context"
	"io"
	"net"
	"os/exec"
)

type runningProc interface {
	Wait() error
	Kill() error
}

type processRunner interface {
	Start(ctx context.Context, bin string, args ...string) (runningProc, error)
}

type execProcessRunner struct{}

func (execProcessRunner) Start(_ context.Context, bin string, args ...string) (runningProc, error) {
	cmd := exec.Command(bin, args...)
	cmd.Dir = "/"
	// Keep child stdout/stderr away from go-plugin's RPC stdout/stderr streams.
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return &execRunningProc{cmd: cmd}, nil
}

type execRunningProc struct {
	cmd *exec.Cmd
}

func (p *execRunningProc) Wait() error {
	return p.cmd.Wait()
}

func (p *execRunningProc) Kill() error {
	if p.cmd.Process == nil {
		return nil
	}
	return p.cmd.Process.Kill()
}

func pickFreePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}
