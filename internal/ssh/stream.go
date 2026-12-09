/**
*
* Licensed to the Apache Software Foundation (ASF) under one
* or more contributor license agreements. See the NOTICE file
* distributed with this work for additional information
* regarding copyright ownership. The ASF licenses this file
* to you under the Apache License, Version 2.0 (the
* "License"); you may not use this file except in compliance
* with the License. You may obtain a copy of the License at
*
* http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing,
* software distributed under the License is distributed on an
* "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
* KIND, either express or implied. See the License for the
* specific language governing permissions and limitations
* under the License.
 */

package ssh

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"sync"
)

// SCPReader streams one remote file over the scp source protocol, without staging it
// locally. The returned size is what the remote announced; Close must always be called.
func SCPReader(ctx context.Context, dialConfig SSHDialConfig, sshContext *GlobalSSHContext, remotePath string) (io.ReadCloser, int64, error) {
	target := fmt.Sprintf("scp download %s@%s:%s", dialConfig.sshUsername, dialConfig.host, remotePath)
	t, err := intializeScpSession(ctx, dialConfig, sshContext, "-f", remotePath, target)
	if err != nil {
		return nil, 0, err
	}
	r := &scpReader{t: t}
	if err := scpAck(t.stdin); err != nil {
		r.Close()
		return nil, 0, t.fail(err)
	}
	for {
		msg, err := readSCPMessage(t.stdout)
		if err != nil {
			r.Close()
			return nil, 0, t.fail(err)
		}
		switch msg[0] {
		case 'T':
			if err := scpAck(t.stdin); err != nil {
				r.Close()
				return nil, 0, t.fail(err)
			}
			continue
		case 'C':
			_, size, _, err := parseSCPFileHeader(msg)
			if err != nil {
				r.Close()
				return nil, 0, t.fail(err)
			}
			if err := scpAck(t.stdin); err != nil {
				r.Close()
				return nil, 0, t.fail(err)
			}
			r.remaining = size
			return r, size, nil
		case 'D':
			r.Close()
			return nil, 0, t.fail(errors.New("remote path is a directory"))
		default:
			r.Close()
			return nil, 0, t.fail(fmt.Errorf("unexpected scp message %q", msg))
		}
	}
}

type scpReader struct {
	t         *scpTransfer
	remaining int64
	err       error
	once      sync.Once
}

func (r *scpReader) Read(b []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	if r.remaining == 0 {
		r.err = r.finish()
		if r.err == nil {
			r.err = io.EOF
		}
		return 0, r.err
	}
	if int64(len(b)) > r.remaining {
		b = b[:r.remaining]
	}
	n, err := r.t.stdout.Read(b)
	r.remaining -= int64(n)
	if err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		r.err = r.t.fail(err)
		return n, r.err
	}
	return n, nil
}

// finish reads the remote's end-of-file marker and waits for it to exit.
func (r *scpReader) finish() error {
	b, err := r.t.stdout.ReadByte()
	if err != nil {
		return r.t.fail(fmt.Errorf("reading end of file marker: %w", err))
	}
	if b != scpOK {
		return r.t.fail(errors.New("remote reported a transfer error at end of file"))
	}
	if err := scpAck(r.t.stdin); err != nil {
		return r.t.fail(err)
	}
	if err := r.t.finish(); err != nil {
		return err
	}
	return nil
}

func (r *scpReader) Close() error {
	r.once.Do(r.t.close)
	return nil
}

// SCPWrite streams exactly size bytes from src to remotePath over the scp sink protocol.
func SCPWrite(ctx context.Context, dialConfig SSHDialConfig, sshContext *GlobalSSHContext, remotePath string, src io.Reader, size int64, mode os.FileMode) error {
	target := fmt.Sprintf("scp upload %s@%s:%s", dialConfig.sshUsername, dialConfig.host, remotePath)
	t, err := intializeScpSession(ctx, dialConfig, sshContext, "-t", remotePath, target)
	if err != nil {
		return err
	}
	defer t.close()
	if err := sendSCPFile(t.stdout, t.stdin, src, path.Base(remotePath), mode, size); err != nil {
		return t.fail(err)
	}
	return t.finish()
}

// CommandReader streams command's stdout; Read at EOF reports its failure, Close does not wait.
func CommandReader(ctx context.Context, dialConfig SSHDialConfig, sshContext *GlobalSSHContext, command, target string) (io.ReadCloser, error) {
	client, err := dialSSH(ctx, dialConfig, sshContext)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", target, err)
	}
	session, err := client.NewSession()
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("%s: opening session: %w", target, err)
	}
	stdout, err := session.StdoutPipe()
	if err != nil {
		session.Close()
		client.Close()
		return nil, fmt.Errorf("%s: %w", target, err)
	}
	c := &commandReader{ctx: ctx, target: target, client: client, session: session, stdout: stdout, stderr: &tailBuffer{max: maxStderr}, done: make(chan struct{})}
	session.Stderr = c.stderr
	go func() {
		select {
		case <-ctx.Done():
			session.Close()
		case <-c.done:
		}
	}()
	if err := session.Start(command); err != nil {
		c.release()
		return nil, fmt.Errorf("%s: starting command: %w", target, err)
	}
	return c, nil
}

type commandReader struct {
	ctx     context.Context
	target  string
	client  *pooledClient
	session interface {
		Wait() error
		Close() error
	}
	stdout io.Reader
	stderr *tailBuffer
	done   chan struct{}
	once   sync.Once
	// waited caches the command's exit, since a second session.Wait blocks forever.
	waited  sync.Once
	waitErr error
}

// maxStderr bounds what a streamed command's stderr may hold: only its tail is reported.
const maxStderr = 64 << 10

// tailBuffer keeps the last max bytes written to it.
type tailBuffer struct {
	mu  sync.Mutex
	buf []byte
	max int
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if over := len(t.buf) - t.max; over > 0 {
		t.buf = append(t.buf[:0], t.buf[over:]...)
	}
	return len(p), nil
}

func (t *tailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(t.buf)
}

func (c *commandReader) Read(b []byte) (int, error) {
	n, err := c.stdout.Read(b)
	if errors.Is(err, io.EOF) {
		if werr := c.wait(); werr != nil {
			return n, werr
		}
	}
	return n, err
}

func (c *commandReader) wait() error {
	c.waited.Do(func() { c.waitErr = c.exit() })
	return c.waitErr
}

func (c *commandReader) exit() error {
	if err := c.session.Wait(); err != nil {
		if ctxErr := c.ctx.Err(); ctxErr != nil {
			return fmt.Errorf("%s: %w", c.target, ctxErr)
		}
		if remote := strings.TrimSpace(c.stderr.String()); remote != "" {
			return fmt.Errorf("%s: %w (remote: %s)", c.target, err, remote)
		}
		return fmt.Errorf("%s: %w", c.target, err)
	}
	return nil
}

func (c *commandReader) release() {
	c.once.Do(func() {
		close(c.done)
		c.session.Close()
		c.client.Close()
	})
}

func (c *commandReader) Close() error {
	c.release()
	return nil
}
