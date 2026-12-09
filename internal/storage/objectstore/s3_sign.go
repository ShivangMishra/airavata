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
	"encoding/base64"
	"encoding/hex"
	"errors"
	"mime"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/transfer"
)

// Stat reads the object's own full-object checksums too.
func (s *Store) Stat(ctx context.Context, p string) (storage.ObjectInfo, error) {
	k, err := s.key("stat", p)
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	if strings.HasSuffix(p, "/") {
		return storage.ObjectInfo{}, storage.Wrap(storage.ErrNotFound, "stat", p, errors.New("a prefix is not an object"))
	}
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket:       aws.String(s.bucketName),
		Key:          aws.String(k),
		ChecksumMode: types.ChecksumModeEnabled,
	})
	if err != nil {
		return storage.ObjectInfo{}, s.wrap("stat", p, err)
	}
	info := storage.ObjectInfo{
		Path:      p,
		Size:      aws.ToInt64(out.ContentLength),
		ModTime:   aws.ToTime(out.LastModified),
		VersionID: aws.ToString(out.VersionId),
		Revision:  aws.ToString(out.ETag),
	}
	whole := out.ChecksumType == types.ChecksumTypeFullObject || out.ChecksumType == ""
	if crc := aws.ToString(out.ChecksumCRC32C); whole && crc != "" && !strings.Contains(crc, "-") {
		info.Checksums = storage.Checksums{storage.CRC32C: crc}
	}
	if sum := aws.ToString(out.ChecksumSHA256); whole && sum != "" && !strings.Contains(sum, "-") {
		if raw, err := base64.StdEncoding.DecodeString(sum); err == nil {
			if info.Checksums == nil {
				info.Checksums = storage.Checksums{}
			}
			info.Checksums[storage.SHA256] = hex.EncodeToString(raw)
		}
	}
	return info, nil
}

// s3ReadSigner is an anonymous bucket's store: plain object URLs, no uploads.
type s3ReadSigner struct {
	*Store
	endpoint       string
	region         string
	forcePathStyle bool
}

func (s *s3ReadSigner) SignGet(_ context.Context, p string, ttl time.Duration) (storage.SignedRequest, error) {
	k, err := s.key("sign", p)
	if err != nil {
		return storage.SignedRequest{}, err
	}
	u, err := s.plainURL(k)
	if err != nil {
		return storage.SignedRequest{}, s.wrap("sign", p, err)
	}
	return storage.SignedRequest{
		Method:    http.MethodGet,
		URL:       u,
		ExpiresAt: time.Now().Add(ttl),
	}, nil
}

// plainURL is the object's unsigned URL, addressed as the SDK would address it.
func (s *s3ReadSigner) plainURL(key string) (string, error) {
	u := &url.URL{Scheme: "https", Host: "s3." + s.region + ".amazonaws.com"}
	if s.endpoint != "" {
		parsed, err := url.Parse(s.endpoint)
		if err != nil {
			return "", err
		}
		u = parsed
	}
	base := strings.TrimRight(u.Path, "/")
	segs := []string{s.bucketName}
	// A dotted bucket name cannot be a TLS host label, so it is addressed by path.
	if !s.forcePathStyle && !(u.Scheme == "https" && strings.Contains(s.bucketName, ".")) {
		u.Host = s.bucketName + "." + u.Host
		segs = nil
	}
	segs = append(segs, strings.Split(key, "/")...)
	escaped := make([]string, len(segs))
	for i, seg := range segs {
		// S3 reads a literal "+" in a path as a space.
		escaped[i] = strings.ReplaceAll(url.PathEscape(seg), "+", "%2B")
	}
	u.Path = base + "/" + strings.Join(segs, "/")
	u.RawPath = base + "/" + strings.Join(escaped, "/")
	return u.String(), nil
}

// s3Signer is a store whose access key can sign reads and uploads.
type s3Signer struct{ *Store }

func (s *s3Signer) SignGet(ctx context.Context, p string, ttl time.Duration) (storage.SignedRequest, error) {
	return s.signGet(ctx, p, ttl)
}

func (s *Store) presigner() *s3.PresignClient {
	return s3.NewPresignClient(s.client, func(o *s3.PresignOptions) {
		o.ClientOptions = append(o.ClientOptions, func(o *s3.Options) {
			o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		})
	})
}

func (s *Store) signGet(ctx context.Context, p string, ttl time.Duration) (storage.SignedRequest, error) {
	k, err := s.key("sign", p)
	if err != nil {
		return storage.SignedRequest{}, err
	}
	name := path.Base(p)
	if name == "." || name == "/" || name == "" {
		name = "download"
	}
	disposition := mime.FormatMediaType("attachment", map[string]string{"filename": name})
	req, err := s.presigner().PresignGetObject(ctx, &s3.GetObjectInput{
		Bucket:                     aws.String(s.bucketName),
		Key:                        aws.String(k),
		ResponseContentDisposition: aws.String(disposition),
		RequestPayer:               s.payer(),
	}, s3.WithPresignExpires(ttl))
	if err != nil {
		return storage.SignedRequest{}, s.wrap("sign", p, err)
	}
	return signed(req, ttl), nil
}

func (s *Store) payer() types.RequestPayer {
	if s.requesterPays {
		return types.RequestPayerRequester
	}
	return ""
}

func signed(req *v4.PresignedHTTPRequest, ttl time.Duration) storage.SignedRequest {
	headers := http.Header{}
	for name, values := range req.SignedHeader {
		if !strings.EqualFold(name, "Host") {
			headers[http.CanonicalHeaderKey(name)] = values
		}
	}
	if len(headers) == 0 {
		headers = nil
	}
	return storage.SignedRequest{URL: req.URL, Method: req.Method, Headers: headers, ExpiresAt: time.Now().Add(ttl).UTC()}
}

// PlanUpload returns one signed PUT up to the threshold and a multipart upload above it.
func (s *s3Signer) PlanUpload(ctx context.Context, p string, size int64, sums storage.Checksums, ttl time.Duration) (storage.UploadPlan, error) {
	k, err := s.key("plan upload", p)
	if err != nil {
		return storage.UploadPlan{}, err
	}
	if size <= s.limits.Threshold {
		return s.planPut(ctx, p, k, size, sums, ttl)
	}
	partSize, parts, err := transfer.PartSize(size, s.limits)
	if err != nil {
		return storage.UploadPlan{}, storage.Wrap(storage.ErrInvalid, "plan upload", p, storage.Reason(err.Error()))
	}
	uploadID, _, err := s.createUpload(ctx, k, storage.WriteOptions{Size: size})
	if err != nil {
		return storage.UploadPlan{}, s.wrap("plan upload", p, err)
	}
	return storage.UploadPlan{
		Kind:      storage.UploadS3Multipart,
		Ref:       &storage.UploadRef{Path: p, UploadID: uploadID},
		PartSize:  partSize,
		PartCount: parts,
	}, nil
}

func (s *s3Signer) planPut(ctx context.Context, p, k string, size int64, sums storage.Checksums, ttl time.Duration) (storage.UploadPlan, error) {
	if size < 0 {
		return storage.UploadPlan{}, storage.Wrap(storage.ErrInvalid, "plan upload", p, reasonf("size %d is unknown", size))
	}
	in := &s3.PutObjectInput{
		Bucket:        aws.String(s.bucketName),
		Key:           aws.String(k),
		ContentLength: aws.Int64(size),
		RequestPayer:  s.payer(),
	}
	if sum, ok := sums[storage.SHA256]; ok {
		raw, err := hex.DecodeString(sum)
		if err != nil || len(raw) != 32 {
			return storage.UploadPlan{}, storage.Wrap(storage.ErrInvalid, "plan upload", p, storage.Reason("sha256 must be 64 hex digits"))
		}
		in.ChecksumSHA256 = aws.String(base64.StdEncoding.EncodeToString(raw))
	}
	if s.sse != nil {
		in.ServerSideEncryption = types.ServerSideEncryption(s.sse.Mode)
		if s.sse.KMSKeyID != "" {
			in.SSEKMSKeyId = aws.String(s.sse.KMSKeyID)
		}
	}
	req, err := s.presigner().PresignPutObject(ctx, in, s3.WithPresignExpires(ttl))
	if err != nil {
		return storage.UploadPlan{}, s.wrap("plan upload", p, err)
	}
	put := signed(req, ttl)
	return storage.UploadPlan{Kind: storage.UploadSinglePut, Put: &put}, nil
}

// SignParts binds each part to its size and CRC32C.
func (s *s3Signer) SignParts(ctx context.Context, ref storage.UploadRef, parts []storage.PartSpec, ttl time.Duration) ([]storage.SignedRequest, error) {
	k, err := s.key("sign part", ref.Path)
	if err != nil {
		return nil, err
	}
	invalid := func(format string, args ...any) error {
		return storage.Wrap(storage.ErrInvalid, "sign part", ref.Path, reasonf(format, args...))
	}
	if ref.UploadID == "" {
		return nil, invalid("upload id is required")
	}
	out := make([]storage.SignedRequest, 0, len(parts))
	presigner := s.presigner()
	for _, part := range parts {
		if part.Number < 1 || part.Number > s.limits.MaxParts {
			return nil, invalid("part number %d out of range", part.Number)
		}
		if part.Size < 1 || part.Size > maxPartSize {
			return nil, invalid("part %d: size %d out of range", part.Number, part.Size)
		}
		crc := part.Checksums[storage.CRC32C]
		if raw, err := base64.StdEncoding.DecodeString(crc); err != nil || len(raw) != 4 {
			return nil, invalid("part %d: a base64 crc32c checksum is required", part.Number)
		}
		req, err := presigner.PresignUploadPart(ctx, &s3.UploadPartInput{
			Bucket:         aws.String(s.bucketName),
			Key:            aws.String(k),
			UploadId:       aws.String(ref.UploadID),
			PartNumber:     aws.Int32(int32(part.Number)),
			ContentLength:  aws.Int64(part.Size),
			ChecksumCRC32C: aws.String(crc),
			RequestPayer:   s.payer(),
		}, s3.WithPresignExpires(ttl))
		if err != nil {
			return nil, s.wrap("sign part", ref.Path, err)
		}
		out = append(out, signed(req, ttl))
	}
	return out, nil
}

// CompleteUpload assembles the parts, checking whole's CRC32C where the upload allows.
func (s *s3Signer) CompleteUpload(ctx context.Context, ref storage.UploadRef, parts []storage.CompletedPart, whole storage.Checksums) (storage.ObjectInfo, error) {
	k, err := s.key("complete", ref.Path)
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	invalid := func(format string, args ...any) error {
		return storage.Wrap(storage.ErrInvalid, "complete", ref.Path, reasonf(format, args...))
	}
	if ref.UploadID == "" || len(parts) == 0 {
		return storage.ObjectInfo{}, invalid("upload id and parts are required")
	}
	sorted := slices.SortedFunc(slices.Values(parts), func(a, b storage.CompletedPart) int { return a.Number - b.Number })
	completed := make([]types.CompletedPart, 0, len(sorted))
	for i, part := range sorted {
		if part.Number != i+1 {
			return storage.ObjectInfo{}, invalid("missing part %d", i+1)
		}
		if part.ETag == "" {
			return storage.ObjectInfo{}, invalid("part %d has no etag", part.Number)
		}
		cp := types.CompletedPart{PartNumber: aws.Int32(int32(part.Number)), ETag: aws.String(part.ETag)}
		if crc := part.Checksums[storage.CRC32C]; crc != "" {
			cp.ChecksumCRC32C = aws.String(crc)
		}
		completed = append(completed, cp)
	}
	in := &s3.CompleteMultipartUploadInput{
		Bucket:          aws.String(s.bucketName),
		Key:             aws.String(k),
		UploadId:        aws.String(ref.UploadID),
		MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
	}
	crc, fullObject := whole[storage.CRC32C]
	if fullObject {
		in.ChecksumType = types.ChecksumTypeFullObject
		in.ChecksumCRC32C = aws.String(crc)
	}
	_, err = s.client.CompleteMultipartUpload(ctx, in)
	if err != nil && fullObject && refusesChecksumType(err) {
		in.ChecksumType, in.ChecksumCRC32C = "", nil
		_, err = s.client.CompleteMultipartUpload(ctx, in)
	}
	if err != nil {
		// A client's checksum that disagrees with its parts is the client's error.
		if code(err) == "BadDigest" {
			return storage.ObjectInfo{}, storage.Wrap(storage.ErrInvalid, "complete", ref.Path,
				errors.Join(storage.Reason("the whole-object checksum does not match the parts"), err))
		}
		return storage.ObjectInfo{}, s.wrap("complete", ref.Path, err)
	}
	return s.Stat(ctx, ref.Path)
}

func (s *s3Signer) AbortUpload(ctx context.Context, ref storage.UploadRef) error {
	k, err := s.key("abort", ref.Path)
	if err != nil {
		return err
	}
	_, err = s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket:   aws.String(s.bucketName),
		Key:      aws.String(k),
		UploadId: aws.String(ref.UploadID),
	})
	return s.wrap("abort", ref.Path, err)
}
