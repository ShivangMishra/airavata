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

// Package objectstore implements the storage SPI over S3 and S3-compatible servers, with
// each client built explicitly from the storage's own config and credential.
package objectstore

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"iter"
	"log/slog"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"github.com/apache/airavata/internal/storage"
)

// pathRules are an object key's: relative, at most 1024 bytes as S3 allows.
var pathRules = storage.PathRules{MaxLen: 1024}

// Store is one opened bucket, confined to a key prefix.
type Store struct {
	client     *s3.Client
	bucketName string
	prefix     string
	sse        *SSE
	// requesterPays makes signed requests carry x-amz-request-payer.
	requesterPays bool
	limits        storage.PartLimits
	// budget bounds the bytes this driver's writes hold in memory.
	budget *byteBudget
	// concurrency is how many parts one stream sends at once.
	concurrency int
	closer      func()
}

func (s *Store) key(op, p string) (string, error) {
	if _, err := storage.CleanPath(p, pathRules); err != nil {
		return "", err
	}
	if len(s.prefix)+len(p) > pathRules.MaxLen {
		return "", storage.Wrap(storage.ErrInvalid, op, p, storage.Reason("path too long"))
	}
	return s.prefix + p, nil
}

func (s *Store) wrap(op, p string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%s %q: %w", op, p, err)
	}
	if class := classifyS3(err); class != nil {
		if r := reasonOf(err); r != "" {
			err = errors.Join(r, err)
		}
		return storage.Wrap(class, op, p, err)
	}
	slog.Warn("unclassified S3 error", "op", op, "path", p, "error", err)
	return &unclassified{op: op, path: p, err: err}
}

// unclassified keeps an unknown provider error for errors.As; its message never carries the provider's text.
type unclassified struct {
	op, path string
	err      error
}

func (e *unclassified) Error() string {
	var api smithy.APIError
	if errors.As(e.err, &api) {
		return fmt.Sprintf("%s %q: S3 error %s", e.op, e.path, api.ErrorCode())
	}
	return fmt.Sprintf("%s %q: unexpected storage error", e.op, e.path)
}

func (e *unclassified) Unwrap() error { return e.err }

// reasonf is a reason Airavata words itself, safe to show a caller.
func reasonf(format string, args ...any) storage.Reason {
	return storage.Reason(fmt.Sprintf(format, args...))
}

func (s *Store) PartLimits() storage.PartLimits { return s.limits }

// List walks every object under prefix; keys ending in "/" are folder markers, not files.
func (s *Store) List(ctx context.Context, prefix string, opts storage.ListOptions) iter.Seq2[storage.ObjectInfo, error] {
	return func(yield func(storage.ObjectInfo, error) bool) {
		if prefix != "" {
			if _, err := s.key("list", prefix); err != nil {
				yield(storage.ObjectInfo{}, err)
				return
			}
		}
		var token *string
		for {
			out, err := s.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
				Bucket:            aws.String(s.bucketName),
				Prefix:            aws.String(s.prefix + prefix),
				MaxKeys:           aws.Int32(pageSize(opts.PageSize)),
				ContinuationToken: token,
			})
			if err != nil {
				yield(storage.ObjectInfo{}, s.wrap("list", prefix, err))
				return
			}
			for _, o := range out.Contents {
				if strings.HasSuffix(aws.ToString(o.Key), "/") {
					continue
				}
				if !yield(s.listed(o), nil) {
					return
				}
			}
			if !aws.ToBool(out.IsTruncated) || aws.ToString(out.NextContinuationToken) == "" {
				return
			}
			token = out.NextContinuationToken
		}
	}
}

func pageSize(n int) int32 {
	if n <= 0 || n > 1000 {
		return 1000
	}
	return int32(n)
}

func (s *Store) listed(o types.Object) storage.ObjectInfo {
	return storage.ObjectInfo{
		Path:     strings.TrimPrefix(aws.ToString(o.Key), s.prefix),
		Size:     aws.ToInt64(o.Size),
		ModTime:  aws.ToTime(o.LastModified),
		Revision: aws.ToString(o.ETag),
	}
}

func (s *Store) NewReader(ctx context.Context, p string, opts storage.ReadOptions) (io.ReadCloser, storage.ObjectInfo, error) {
	k, err := s.key("read", p)
	if err != nil {
		return nil, storage.ObjectInfo{}, err
	}
	if opts.Offset < 0 || opts.Length < 0 {
		return nil, storage.ObjectInfo{}, storage.Wrap(storage.ErrInvalid, "read", p, storage.Reason("negative range"))
	}
	info, err := s.Stat(ctx, p)
	if err != nil {
		return nil, storage.ObjectInfo{}, err
	}
	if opts.Offset > info.Size {
		return nil, storage.ObjectInfo{}, storage.Wrap(storage.ErrInvalid, "read", p, storage.Reason("range out of bounds"))
	}
	if opts.Offset == info.Size {
		return io.NopCloser(strings.NewReader("")), info, nil
	}
	rng := fmt.Sprintf("bytes=%d-", opts.Offset)
	if opts.Length > 0 {
		rng = fmt.Sprintf("bytes=%d-%d", opts.Offset, opts.Offset+opts.Length-1)
	}
	in := &s3.GetObjectInput{Bucket: aws.String(s.bucketName), Key: aws.String(k), Range: aws.String(rng)}
	// Pinned to the revision just stat'ed, so the bytes and the info describe one object.
	if info.Revision != "" {
		in.IfMatch = aws.String(info.Revision)
	}
	out, err := s.client.GetObject(ctx, in)
	if err != nil {
		return nil, storage.ObjectInfo{}, s.wrap("read", p, err)
	}
	return out.Body, info, nil
}

func (s *Store) Delete(ctx context.Context, p string) error {
	k, err := s.key("delete", p)
	if err != nil {
		return err
	}
	_, err = s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(s.bucketName), Key: aws.String(k)})
	if err := s.wrap("delete", p, err); err != nil && storage.Classify(err) != storage.ErrNotFound {
		return err
	}
	return nil
}

func (s *Store) Close() error {
	if s.closer != nil {
		s.closer()
	}
	return nil
}

// sums hashes a stream with every algorithm Airavata records.
type sums struct {
	sha, md hash.Hash
	crc     hash.Hash32
	w       io.Writer
}

func newSums() *sums {
	s := &sums{sha: sha256.New(), md: md5.New(), crc: crc32.New(crc32.MakeTable(crc32.Castagnoli))}
	s.w = io.MultiWriter(s.sha, s.md, s.crc)
	return s
}

func (s *sums) Write(b []byte) { s.w.Write(b) }

func (s *sums) result() storage.Checksums {
	var crc [4]byte
	binary.BigEndian.PutUint32(crc[:], s.crc.Sum32())
	return storage.Checksums{
		storage.SHA256: hex.EncodeToString(s.sha.Sum(nil)),
		storage.CRC32C: base64.StdEncoding.EncodeToString(crc[:]),
		storage.MD5:    hex.EncodeToString(s.md.Sum(nil)),
	}
}

// Browse lists one level under prefix with S3's own resumable pages.
func (s *Store) Browse(ctx context.Context, prefix string, opts storage.BrowseOptions) (storage.BrowsePage, error) {
	if prefix != "" {
		if _, err := s.key("browse", prefix); err != nil {
			return storage.BrowsePage{}, err
		}
	}
	in := &s3.ListObjectsV2Input{
		Bucket:    aws.String(s.bucketName),
		Prefix:    aws.String(s.prefix + prefix),
		Delimiter: aws.String("/"),
		MaxKeys:   aws.Int32(pageSize(opts.PageSize)),
	}
	if opts.PageToken != "" {
		raw, err := base64.RawURLEncoding.DecodeString(opts.PageToken)
		if err != nil || len(raw) == 0 {
			return storage.BrowsePage{}, storage.Wrap(storage.ErrInvalid, "browse", prefix, storage.Reason("malformed page token"))
		}
		in.ContinuationToken = aws.String(string(raw))
	}
	out, err := s.client.ListObjectsV2(ctx, in)
	if err != nil {
		return storage.BrowsePage{}, s.wrap("browse", prefix, err)
	}
	var page storage.BrowsePage
	for _, cp := range out.CommonPrefixes {
		page.Prefixes = append(page.Prefixes, strings.TrimPrefix(aws.ToString(cp.Prefix), s.prefix))
	}
	for _, o := range out.Contents {
		if strings.HasSuffix(aws.ToString(o.Key), "/") {
			continue
		}
		page.Objects = append(page.Objects, s.listed(o))
	}
	if next := aws.ToString(out.NextContinuationToken); aws.ToBool(out.IsTruncated) && next != "" {
		page.NextPageToken = base64.RawURLEncoding.EncodeToString([]byte(next))
	}
	return page, nil
}
