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

// Package storage is the storage SPI: one stream-based interface every storage protocol implements.
package storage

import (
	"context"
	"encoding/json"
	"io"
	"io/fs"
	"iter"
	"net/http"
	"time"
)

// Kind names a storage protocol family.
type Kind string

const (
	// KindSCP is a host reached over SSH, used for SCP storages and HPC work areas.
	KindSCP Kind = "SCP"
	// KindS3 is an S3-compatible object store.
	KindS3 Kind = "S3"
)

// CredentialKind names a credential a driver authenticates with, as the credentials API names it.
type CredentialKind string

// CredentialAWSAccessKey is the credential an S3 driver authenticates with.
const CredentialAWSAccessKey CredentialKind = "AWS_ACCESS_KEY"

// AccessKey is the opened secret of an AWS_ACCESS_KEY credential, passed to an S3 driver as Target.Secret.
type AccessKey struct {
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
}

// Config is a driver's parsed, validated, non-secret storage configuration.
type Config any

// Driver opens stores of one kind; it does I/O only, after a service has authorised and built a Target.
type Driver interface {
	Kind() Kind
	// CredentialKinds lists the credential kinds the driver accepts; empty means it takes an SSH credential.
	CredentialKinds() []CredentialKind
	// ParseConfig strictly decodes, validates and normalises a storage's config.
	ParseConfig(raw json.RawMessage) (Config, error)
	// ConfigSchema is the JSON Schema of the config ParseConfig accepts.
	ConfigSchema() json.RawMessage
	// PathRules says which object paths this kind accepts.
	PathRules() PathRules
	// URI renders a display URI for p on a storage (s3://bucket/key, sftp://host/path).
	URI(cfg Config, p string) string
	// Open returns a Store confined to the storage's bucket/prefix or root path.
	Open(ctx context.Context, t Target) (Store, error)
}

// Target is everything a driver needs to open one storage.
type Target struct {
	StorageID string
	Config    Config
	// Secret is the opened credential (an SSH credential, or an AccessKey), or nil.
	Secret any
	// Actor is the user the connection acts for (SSH interactive auth, audit).
	Actor string
	// HTTP is built explicitly per storage; never http.DefaultClient.
	HTTP *http.Client
}

// Store is one opened storage. Paths are relative to the storage's root or prefix.
type Store interface {
	Stat(ctx context.Context, p string) (ObjectInfo, error)
	// List yields every object whose path starts with prefix, in lexical order.
	List(ctx context.Context, prefix string, opts ListOptions) iter.Seq2[ObjectInfo, error]
	NewReader(ctx context.Context, p string, opts ReadOptions) (io.ReadCloser, ObjectInfo, error)
	NewWriter(ctx context.Context, p string, opts WriteOptions) (Writer, error)
	Delete(ctx context.Context, p string) error
	Close() error
}

// Writer has no Close that could publish a truncated object: defer Abort, write, then Commit.
type Writer interface {
	io.Writer
	// Commit publishes the object. Call it only after every byte was written successfully.
	Commit() (ObjectInfo, error)
	// Abort discards the write. Safe to defer; a no-op after Commit.
	Abort() error
}

// Digester is a Writer that hashes what it sends (S3), so the copy engine need not hash the bytes again.
type Digester interface {
	// Digests holds SHA256 and CRC32C, plus any algorithm the WriteOptions declared.
	Digests() Checksums
}

// Algo is a checksum algorithm.
type Algo string

const (
	// SHA256 values are lowercase hex.
	SHA256 Algo = "sha256"
	// CRC32C values are the base64 of the big-endian four bytes, as S3 and GCS report them.
	CRC32C Algo = "crc32c"
	// MD5 values are lowercase hex.
	MD5 Algo = "md5"
)

// Checksums maps an algorithm to a whole-object checksum.
type Checksums map[Algo]string

// ObjectInfo describes one object; List fills no Checksums or VersionID, and an ETag is never a checksum.
type ObjectInfo struct {
	Path      string
	Size      int64
	ModTime   time.Time
	VersionID string
	// Revision is an opaque change marker (ETag, generation, size and mtime), compared for equality only.
	Revision  string
	Checksums Checksums
	// Mode holds the permission bits where the store has them (SSH), else 0.
	Mode fs.FileMode
}

// ListOptions tunes a listing.
type ListOptions struct {
	// PageSize bounds how many entries one provider request returns; 0 is the driver default.
	PageSize int
}

// ReadOptions selects a byte range. Length 0 reads to the end.
type ReadOptions struct {
	Offset int64
	Length int64
}

// WriteOptions describes an object about to be written.
type WriteOptions struct {
	// Size is the exact byte count, or -1 when unknown. Some stores need it (SCP).
	Size int64
	// Checksums declared here are verified by the provider where it can.
	Checksums   Checksums
	ContentType string
	Metadata    map[string]string
	// Mode is a new file's permission bits where the store has them; 0 is the store's default.
	Mode fs.FileMode
}

// PathChecker is a driver whose path rules depend on a storage's config (SSH rootPath); services call it on input paths.
type PathChecker interface {
	CheckPath(cfg Config, p string) error
}

// Hasher is a store that hashes an object in place (SSH: sha256sum), so the engine can verify without reading back.
type Hasher interface {
	Hash(ctx context.Context, p string, algo Algo) (string, error)
}

// DirStatter is a store with real directories (SSH), so staging can tell an empty directory from a missing one.
type DirStatter interface {
	DirExists(ctx context.Context, p string) (bool, error)
}

// PartLimits are a provider's large-object limits.
type PartLimits struct {
	MinPartSize   int64
	MaxParts      int
	MaxObjectSize int64
	// Threshold is the size from which a part upload is used instead of one stream.
	Threshold int64
}

// MultipartWriter is a store that takes an object in parts written in parallel (S3); the engine uses it for large objects.
type MultipartWriter interface {
	PartLimits() PartLimits
	NewMultipartWriter(ctx context.Context, p string, opts WriteOptions) (PartWriter, error)
}

// PartWriter receives numbered parts (from 1) in any order and from any goroutine.
type PartWriter interface {
	WritePart(ctx context.Context, number int, r io.Reader, size int64) error
	// Commit assembles the parts, checked against whole; the result carries only checksums the provider holds.
	Commit(whole Checksums) (ObjectInfo, error)
	// Abort discards the parts; a no-op after Commit or Detach.
	Abort() error
}

// ServerSideCopier copies from another store without the bytes passing through Airavata (S3 on one endpoint); ErrUnsupported when it cannot.
type ServerSideCopier interface {
	CopyFrom(ctx context.Context, src Store, from ObjectInfo, p string, parallelism int) (ObjectInfo, error)
}

// SessionReserver is a store with a bounded number of sessions (SSH); the engine reserves a copy's sessions at once.
type SessionReserver interface {
	ReserveSessions(ctx context.Context, peer Store) (context.Context, func(), error)
}

// UploadedPart is a part a provider holds for an upload in progress.
type UploadedPart struct {
	Number int
	Size   int64
	// CRC32C is the part's checksum as the provider reports it (base64), or "" when it reports none.
	CRC32C string
}

// ResumableMultipartWriter is a MultipartWriter whose uploads a retried copy can reopen (S3).
type ResumableMultipartWriter interface {
	MultipartWriter
	// ResumeMultipartWriter reopens an upload at p and lists the parts the provider holds; ErrNotFound when it is gone.
	ResumeMultipartWriter(ctx context.Context, p, uploadID string) (ResumablePartWriter, []UploadedPart, error)
	// AbortMultipartUpload aborts an upload at p by its id without reopening it; nil when it is already gone.
	AbortMultipartUpload(ctx context.Context, p, uploadID string) error
}

// ResumablePartWriter is a PartWriter whose upload can be left open for a later attempt.
type ResumablePartWriter interface {
	PartWriter
	UploadID() string
	// Detach lets the writer go and leaves the upload open; Abort is then a no-op.
	Detach()
}

// PartVerifier is a PartWriter whose provider checked each part's checksum (S3), so the engine can claim PART_CHECKSUMS.
type PartVerifier interface {
	PartsVerified() bool
}
