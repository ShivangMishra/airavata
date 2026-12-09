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

package objectstore

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/transfer"
)

// NewWriter streams one PUT below the threshold, else parts as they fill, each holding its own budget.
func (s *Store) NewWriter(ctx context.Context, p string, opts storage.WriteOptions) (storage.Writer, error) {
	k, err := s.key("write", p)
	if err != nil {
		return nil, err
	}
	if len(p) > 0 && p[len(p)-1] == '/' {
		return nil, storage.Wrap(storage.ErrInvalid, "write", p, storage.Reason("cannot write a directory"))
	}
	partSize := s.limits.MinPartSize
	if opts.Size >= s.limits.Threshold {
		size, _, err := transfer.PartSize(opts.Size, s.limits)
		if err != nil {
			return nil, storage.Wrap(storage.ErrInvalid, "write", p, storage.Reason(err.Error()))
		}
		partSize = size
	}
	wctx, cancel := context.WithCancel(ctx)
	w := &writer{store: s, path: p, key: k, opts: opts, parent: ctx, ctx: wctx, cancel: cancel,
		partSize: partSize, sums: newSums(), slots: make(chan struct{}, s.concurrency)}
	// The first part's budget is taken before the caller opens its source.
	if opts.Size != 0 {
		if err := w.grab(); err != nil {
			cancel()
			return nil, err
		}
	}
	return w, nil
}

type chunk struct {
	b    []byte
	free func()
}

// writer is not safe for concurrent use; its parts upload in their own goroutines.
type writer struct {
	store    *Store
	path     string
	key      string
	opts     storage.WriteOptions
	parent   context.Context
	ctx      context.Context
	cancel   context.CancelFunc
	partSize int64
	sums     *sums
	n        int64
	done     bool

	cur  chunk
	held []chunk
	mp   *s3PartWriter
	part int

	slots chan struct{}
	wg    sync.WaitGroup
	mu    sync.Mutex
	err   error
}

// grab takes budget for the next chunk: a part, or what remains of a declared size.
func (w *writer) grab() error {
	size := w.partSize
	if rest := w.opts.Size - w.n; w.opts.Size >= 0 && rest > 0 && rest < size {
		size = rest
	}
	free, err := w.store.budget.take(w.ctx, size)
	if err != nil {
		return err
	}
	w.cur = chunk{b: make([]byte, 0, size), free: free}
	return nil
}

func (w *writer) Write(b []byte) (int, error) {
	if w.done {
		return 0, errors.New("objectstore: write after commit or abort")
	}
	written := 0
	for len(b) > 0 {
		if err := w.failed(); err != nil {
			return written, err
		}
		if w.cur.free == nil {
			if err := w.grab(); err != nil {
				return written, err
			}
		}
		n := copy(w.cur.b[len(w.cur.b):cap(w.cur.b)], b)
		w.cur.b = w.cur.b[:len(w.cur.b)+n]
		w.sums.Write(b[:n])
		w.n += int64(n)
		written += n
		b = b[n:]
		if len(w.cur.b) == cap(w.cur.b) {
			if err := w.filled(); err != nil {
				return written, err
			}
		}
	}
	return written, nil
}

// filled moves a full chunk on: held while a single PUT is still possible, else sent as a part.
func (w *writer) filled() error {
	c := w.cur
	w.cur = chunk{}
	if w.mp == nil {
		w.held = append(w.held, c)
		if w.opts.Size < w.store.limits.Threshold && w.n < w.store.limits.Threshold {
			return nil
		}
		mp, err := w.store.NewMultipartWriter(w.ctx, w.path, w.opts)
		if err != nil {
			return err
		}
		w.mp = mp.(*s3PartWriter)
		held := w.held
		w.held = nil
		for i, c := range held {
			if err := w.send(c); err != nil {
				for _, rest := range held[i+1:] {
					rest.free()
				}
				return err
			}
		}
		return nil
	}
	return w.send(c)
}

// send uploads a chunk as the next part once one of the writer's slots is free.
func (w *writer) send(c chunk) error {
	select {
	case w.slots <- struct{}{}:
	case <-w.ctx.Done():
		c.free()
		return w.ctx.Err()
	}
	w.part++
	n := w.part
	w.wg.Add(1)
	go func() {
		defer func() {
			c.free()
			<-w.slots
			w.wg.Done()
		}()
		if err := w.mp.upload(w.ctx, n, c.b); err != nil {
			w.fail(err)
		}
	}()
	return nil
}

func (w *writer) fail(err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err == nil {
		w.err = err
		w.cancel()
	}
}

func (w *writer) failed() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.err
}

func (w *writer) Commit() (storage.ObjectInfo, error) {
	if w.done {
		return storage.ObjectInfo{}, errors.New("objectstore: commit after commit or abort")
	}
	if w.opts.Size >= 0 && w.n != w.opts.Size {
		w.Abort()
		return storage.ObjectInfo{}, storage.Wrap(storage.ErrInvalid, "commit", w.path,
			reasonf("wrote %d bytes, declared %d", w.n, w.opts.Size))
	}
	got := w.sums.result()
	for algo, want := range w.opts.Checksums {
		if v, ok := got[algo]; ok && v != want {
			w.Abort()
			return storage.ObjectInfo{}, storage.Wrap(storage.ErrInvalid, "commit", w.path, reasonf("%s mismatch", algo))
		}
	}
	if err := w.parent.Err(); err != nil {
		w.Abort()
		return storage.ObjectInfo{}, err
	}
	if w.mp == nil {
		w.done = true
		defer w.release()
		if err := w.put(got[storage.CRC32C]); err != nil {
			return storage.ObjectInfo{}, w.store.wrap("commit", w.path, err)
		}
		return w.store.Stat(w.parent, w.path)
	}
	if len(w.cur.b) > 0 {
		c := w.cur
		w.cur = chunk{}
		if err := w.send(c); err != nil {
			w.Abort()
			return storage.ObjectInfo{}, err
		}
	}
	w.wg.Wait()
	if err := w.failed(); err != nil {
		w.Abort()
		return storage.ObjectInfo{}, err
	}
	w.done = true
	defer w.release()
	return w.mp.Commit(storage.Checksums{storage.CRC32C: got[storage.CRC32C]})
}

// put sends the held chunks as one object, checked by the server against crc.
func (w *writer) put(crc string) error {
	bufs := make([][]byte, 0, len(w.held)+1)
	for _, c := range w.held {
		bufs = append(bufs, c.b)
	}
	bufs = append(bufs, w.cur.b)
	in := &s3.PutObjectInput{
		Bucket:            aws.String(w.store.bucketName),
		Key:               aws.String(w.key),
		Body:              &chunks{bufs: bufs, size: w.n},
		ContentLength:     aws.Int64(w.n),
		ChecksumAlgorithm: types.ChecksumAlgorithmCrc32c,
		ChecksumCRC32C:    aws.String(crc),
		Metadata:          w.opts.Metadata,
	}
	if w.opts.ContentType != "" {
		in.ContentType = aws.String(w.opts.ContentType)
	}
	if sse := w.store.sse; sse != nil {
		in.ServerSideEncryption = types.ServerSideEncryption(sse.Mode)
		if sse.KMSKeyID != "" {
			in.SSEKMSKeyId = aws.String(sse.KMSKeyID)
		}
	}
	_, err := w.store.client.PutObject(w.ctx, in)
	return err
}

// Abort stops the parts in flight and aborts the multipart upload on a context of its own.
func (w *writer) Abort() error {
	if w.done {
		return nil
	}
	w.done = true
	w.cancel()
	w.wg.Wait()
	w.release()
	if w.mp != nil {
		return w.mp.Abort()
	}
	return nil
}

func (w *writer) release() {
	w.cancel()
	for _, c := range w.held {
		c.free()
	}
	w.held = nil
	if w.cur.free != nil {
		w.cur.free()
	}
	w.cur = chunk{}
}

// chunks reads buffers back to back and seeks, so the SDK can sign and retry the body.
type chunks struct {
	bufs      [][]byte
	size, off int64
}

func (c *chunks) Read(p []byte) (int, error) {
	if c.off >= c.size {
		return 0, io.EOF
	}
	pos := c.off
	for _, b := range c.bufs {
		if pos < int64(len(b)) {
			n := copy(p, b[pos:])
			c.off += int64(n)
			return n, nil
		}
		pos -= int64(len(b))
	}
	return 0, io.EOF
}

func (c *chunks) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekCurrent:
		offset += c.off
	case io.SeekEnd:
		offset += c.size
	}
	if offset < 0 {
		return 0, errors.New("objectstore: seek before the start")
	}
	c.off = offset
	return offset, nil
}
