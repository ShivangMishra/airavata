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
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"golang.org/x/sync/semaphore"

	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/transfer"
)

// s3Limits are S3's multipart limits, with the default part size and threshold; S3-compatible servers accept at least these.
var s3Limits = storage.PartLimits{
	MinPartSize:   8 << 20,
	MaxParts:      10000,
	MaxObjectSize: 5 << 40,
	Threshold:     64 << 20,
}

// maxPartSize is S3's largest part.
const maxPartSize = 5 << 30

// completeTimeout bounds the calls Commit and Abort make, which take no context.
const completeTimeout = 10 * time.Minute

// NewMultipartWriter starts an upload checksummed as a full-object CRC32C, so S3 rejects
// a corrupt part and a mis-assembled object; a server that refuses that type gets
// per-part checksums only.
func (s *Store) NewMultipartWriter(ctx context.Context, p string, opts storage.WriteOptions) (storage.PartWriter, error) {
	k, err := s.key("write", p)
	if err != nil {
		return nil, err
	}
	uploadID, fullObject, err := s.createUpload(ctx, k, opts)
	if err != nil {
		return nil, s.wrap("write", p, err)
	}
	return &s3PartWriter{store: s, path: p, key: k, uploadID: uploadID,
		fullObject: fullObject, parts: map[int32]types.CompletedPart{}}, nil
}

// createUpload starts a full-object CRC32C upload, or per-part checksums where refused.
func (s *Store) createUpload(ctx context.Context, k string, opts storage.WriteOptions) (uploadID string, fullObject bool, err error) {
	in := &s3.CreateMultipartUploadInput{
		Bucket:            aws.String(s.bucketName),
		Key:               aws.String(k),
		ChecksumAlgorithm: types.ChecksumAlgorithmCrc32c,
		ChecksumType:      types.ChecksumTypeFullObject,
		Metadata:          opts.Metadata,
	}
	if opts.ContentType != "" {
		in.ContentType = aws.String(opts.ContentType)
	}
	if s.sse != nil {
		in.ServerSideEncryption = types.ServerSideEncryption(s.sse.Mode)
		if s.sse.KMSKeyID != "" {
			in.SSEKMSKeyId = aws.String(s.sse.KMSKeyID)
		}
	}
	out, err := s.client.CreateMultipartUpload(ctx, in)
	fullObject = true
	if err != nil && refusesChecksumType(err) {
		in.ChecksumType = ""
		fullObject = false
		out, err = s.client.CreateMultipartUpload(ctx, in)
	}
	if err != nil {
		return "", false, err
	}
	return aws.ToString(out.UploadId), fullObject, nil
}

func refusesChecksumType(err error) bool {
	switch code(err) {
	case "InvalidRequest", "InvalidArgument", "NotImplemented":
		return true
	}
	return false
}

// code is an S3 error's code, or "".
func code(err error) string {
	var api smithy.APIError
	if errors.As(err, &api) {
		return api.ErrorCode()
	}
	return ""
}

// defaultWriteBudget is the memory a worker's S3 writes may buffer at once.
const defaultWriteBudget = 512 << 20

// defaultPartConcurrency is how many parts one stream sends at once by default.
const defaultPartConcurrency = 5

type byteBudget struct {
	sem *semaphore.Weighted
	max int64
}

func newByteBudget(n int64) *byteBudget {
	return &byteBudget{sem: semaphore.NewWeighted(n), max: n}
}

// take waits for n bytes of the budget (all of it, for more) and returns their release.
func (b *byteBudget) take(ctx context.Context, n int64) (func(), error) {
	n = min(n, b.max)
	if err := b.sem.Acquire(ctx, n); err != nil {
		return nil, err
	}
	return sync.OnceFunc(func() { b.sem.Release(n) }), nil
}

// maxPart is the largest part a relay of an object the store accepts needs.
func (s *Store) maxPart() int64 {
	size, _, _ := transfer.PartSize(s.limits.MaxObjectSize, s.limits)
	return size
}

type s3PartWriter struct {
	store      *Store
	path       string
	key        string
	uploadID   string
	fullObject bool

	mu    sync.Mutex
	parts map[int32]types.CompletedPart
	done  bool
	// unchecked is set when the server acknowledged a part without its checksum.
	unchecked bool
}

// WritePart buffers the part so the SDK can sign it and retry it, within the write budget.
func (w *s3PartWriter) WritePart(ctx context.Context, n int, r io.Reader, size int64) error {
	if n < 1 || n > w.store.limits.MaxParts {
		return storage.Wrap(storage.ErrInvalid, "write part", w.path, reasonf("part number %d out of range", n))
	}
	if size < 0 || size > w.store.maxPart() {
		return storage.Wrap(storage.ErrInvalid, "write part", w.path, reasonf("part size %d out of range", size))
	}
	release, err := w.store.budget.take(ctx, size)
	if err != nil {
		return err
	}
	defer release()
	buf := make([]byte, size)
	if _, err := io.ReadFull(r, buf); err != nil {
		return storage.Wrap(storage.ErrTransient, "write part", w.path, fmt.Errorf("reading part %d: %w", n, err))
	}
	return w.upload(ctx, n, buf)
}

// upload sends one buffered part.
func (w *s3PartWriter) upload(ctx context.Context, n int, buf []byte) error {
	size := int64(len(buf))
	crc := base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint32(nil, crc32.Checksum(buf, crc32.MakeTable(crc32.Castagnoli))))
	out, err := w.store.client.UploadPart(ctx, &s3.UploadPartInput{
		Bucket:            aws.String(w.store.bucketName),
		Key:               aws.String(w.key),
		UploadId:          aws.String(w.uploadID),
		PartNumber:        aws.Int32(int32(n)),
		Body:              bytes.NewReader(buf),
		ContentLength:     aws.Int64(size),
		ChecksumAlgorithm: types.ChecksumAlgorithmCrc32c,
		ChecksumCRC32C:    aws.String(crc),
	})
	if err != nil {
		return w.store.wrap("write part", w.path, err)
	}
	echo := aws.ToString(out.ChecksumCRC32C)
	if echo != "" && echo != crc {
		return storage.Wrap(storage.ErrTransient, "write part", w.path, fmt.Errorf("part %d: the server holds another checksum", n))
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return errors.New("objectstore: part after commit or abort")
	}
	w.unchecked = w.unchecked || echo == ""
	w.parts[int32(n)] = types.CompletedPart{PartNumber: aws.Int32(int32(n)), ETag: out.ETag, ChecksumCRC32C: out.ChecksumCRC32C}
	return nil
}

// PartsVerified reports whether the server acknowledged every part with the checksum sent.
func (w *s3PartWriter) PartsVerified() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return !w.unchecked && len(w.parts) > 0
}

func (w *s3PartWriter) Commit(whole storage.Checksums) (storage.ObjectInfo, error) {
	w.mu.Lock()
	if w.done {
		w.mu.Unlock()
		return storage.ObjectInfo{}, errors.New("objectstore: commit after commit or abort")
	}
	w.done = true
	numbers := slices.Sorted(maps.Keys(w.parts))
	parts := make([]types.CompletedPart, 0, len(numbers))
	for i, n := range numbers {
		if n != int32(i+1) {
			w.mu.Unlock()
			w.abort()
			return storage.ObjectInfo{}, storage.Wrap(storage.ErrInvalid, "commit", w.path, reasonf("missing part %d", i+1))
		}
		parts = append(parts, w.parts[n])
	}
	w.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), completeTimeout)
	defer cancel()
	in := &s3.CompleteMultipartUploadInput{
		Bucket:          aws.String(w.store.bucketName),
		Key:             aws.String(w.key),
		UploadId:        aws.String(w.uploadID),
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
	}
	if crc, ok := whole[storage.CRC32C]; ok && w.fullObject {
		in.ChecksumType = types.ChecksumTypeFullObject
		in.ChecksumCRC32C = aws.String(crc)
	}
	if _, err := w.store.client.CompleteMultipartUpload(ctx, in); err != nil {
		w.abort()
		return storage.ObjectInfo{}, w.store.wrap("commit", w.path, err)
	}
	return w.store.Stat(ctx, w.path)
}

func (w *s3PartWriter) Abort() error {
	w.mu.Lock()
	if w.done {
		w.mu.Unlock()
		return nil
	}
	w.done = true
	w.mu.Unlock()
	return w.abort()
}

func (w *s3PartWriter) abort() error {
	ctx, cancel := context.WithTimeout(context.Background(), completeTimeout)
	defer cancel()
	_, err := w.store.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket:   aws.String(w.store.bucketName),
		Key:      aws.String(w.key),
		UploadId: aws.String(w.uploadID),
	})
	if err != nil && storage.Classify(w.store.wrap("abort", w.path, err)) == storage.ErrNotFound {
		return nil
	}
	return err
}
