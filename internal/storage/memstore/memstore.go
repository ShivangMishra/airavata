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

// Package memstore is an in-memory storage driver for tests. Buckets live as long as
// the Driver, so a test can open the same bucket from a service and inspect it directly.
package memstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"iter"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	credmodel "github.com/apache/airavata/api/credentials/model"
	"github.com/apache/airavata/internal/storage"
)

// Kind is the memstore's storage kind.
const Kind storage.Kind = "MEM"

// Config names a bucket and, optionally, a prefix every path is confined to.
type Config struct {
	Bucket string `json:"bucket"`
	Prefix string `json:"prefix,omitempty"`
}

// Driver is the memstore driver.
type Driver struct {
	kind storage.Kind

	mu      sync.Mutex
	buckets map[string]*Bucket

	// Limits, when set, makes stores implement storage.MultipartWriter with these limits.
	Limits *storage.PartLimits
	// FailOpen, when set, is returned from Open, standing for an unreachable host.
	FailOpen error
	// Credentials, when set, makes the driver stand in for a non-SSH kind taking these.
	Credentials []credmodel.Kind
	// Host makes stores behave as an SSH host does rather than as S3 does.
	Host bool
}

// New returns a driver of Kind whose stores behave as S3 does.
func New() *Driver { return NewKind(Kind) }

// NewHost returns a driver of Kind whose stores behave as an SSH host does.
func NewHost() *Driver {
	d := New()
	d.Host = true
	return d
}

// NewKind returns a memstore driver that registers as kind, for tests that stand it in for a real one.
func NewKind(kind storage.Kind) *Driver {
	return &Driver{kind: kind, buckets: map[string]*Bucket{}}
}

func (d *Driver) Kind() storage.Kind                { return d.kind }
func (d *Driver) CredentialKinds() []credmodel.Kind { return d.Credentials }
func (d *Driver) PathRules() storage.PathRules {
	if d.Host {
		return storage.PathRules{AllowAbsolute: true, MaxLen: 4096, CollapseSegments: true}
	}
	return storage.PathRules{MaxLen: 1024}
}
func (d *Driver) URI(cfg storage.Config, p string) string {
	c, _ := cfg.(Config)
	return "mem://" + c.Bucket + "/" + strings.TrimPrefix(c.Prefix+p, "/")
}

// ConfigSchema describes Config.
func (d *Driver) ConfigSchema() json.RawMessage {
	return json.RawMessage(`{"type":"object","additionalProperties":false,"required":["bucket"],` +
		`"properties":{"bucket":{"type":"string","minLength":1},"prefix":{"type":"string"}}}`)
}

// ParseConfig decodes a Config.
func (d *Driver) ParseConfig(raw json.RawMessage) (storage.Config, error) {
	var c Config
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, err
	}
	if c.Bucket == "" {
		return nil, errors.New("bucket is required")
	}
	return c, nil
}

// Bucket returns the named bucket, creating it on first use.
func (d *Driver) Bucket(name string) *Bucket {
	d.mu.Lock()
	defer d.mu.Unlock()
	b, ok := d.buckets[name]
	if !ok {
		b = &Bucket{objects: map[string]*object{}}
		d.buckets[name] = b
	}
	return b
}

// Open returns a store over the target's bucket.
func (d *Driver) Open(_ context.Context, t storage.Target) (storage.Store, error) {
	if d.FailOpen != nil {
		return nil, storage.Wrap(storage.ErrTransient, "open", "", d.FailOpen)
	}
	c, ok := t.Config.(Config)
	if !ok {
		return nil, fmt.Errorf("memstore: config is %T, not memstore.Config", t.Config)
	}
	s := &Store{bucket: d.Bucket(c.Bucket), prefix: c.Prefix, rules: d.PathRules(), host: d.Host}
	if d.Host {
		return &HostStore{Store: s, s: s}, nil
	}
	if d.Limits != nil {
		return &multipartStore{Store: s, limits: *d.Limits}, nil
	}
	return s, nil
}

// Bucket is a flat keyspace of objects.
type Bucket struct {
	mu      sync.Mutex
	objects map[string]*object
	gen     int64
}

type object struct {
	data    []byte
	modTime time.Time
	gen     int64
	sums    storage.Checksums
	mode    fs.FileMode
}

// Put stores data at key directly, bypassing the Store, for test fixtures.
func (b *Bucket) Put(key string, data []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.gen++
	b.objects[key] = &object{data: slices.Clone(data), modTime: time.Now(), gen: b.gen, sums: checksums(data)}
}

// PutMode is Put with the permission bits Stat reports.
func (b *Bucket) PutMode(key string, data []byte, mode fs.FileMode) {
	b.Put(key, data)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.objects[key].mode = mode
}

// Mode returns the permission bits recorded at key, for test assertions.
func (b *Bucket) Mode(key string) fs.FileMode {
	b.mu.Lock()
	defer b.mu.Unlock()
	if o, ok := b.objects[key]; ok {
		return o.mode
	}
	return 0
}

// Get returns the object at key, for test assertions.
func (b *Bucket) Get(key string) ([]byte, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	o, ok := b.objects[key]
	if !ok {
		return nil, false
	}
	return slices.Clone(o.data), true
}

// Keys returns every key, sorted.
func (b *Bucket) Keys() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Sorted(maps.Keys(b.objects))
}

func checksums(data []byte) storage.Checksums {
	sha := sha256.Sum256(data)
	var crc [4]byte
	binary.BigEndian.PutUint32(crc[:], crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli)))
	return storage.Checksums{
		storage.SHA256: hex.EncodeToString(sha[:]),
		storage.CRC32C: base64.StdEncoding.EncodeToString(crc[:]),
	}
}

// Store is an opened memstore bucket.
type Store struct {
	bucket *Bucket
	prefix string
	rules  storage.PathRules
	host   bool
}

func (s *Store) key(_, p string) (string, error) {
	if s.rules.CollapseSegments {
		p = collapse(p)
	}
	if _, err := storage.CleanPath(p, s.rules); err != nil {
		return "", err
	}
	return s.prefix + p, nil
}

// collapse drops empty and "." segments as a POSIX path lookup does.
func collapse(p string) string {
	var segs []string
	for seg := range strings.SplitSeq(p, "/") {
		if seg != "" && seg != "." {
			segs = append(segs, seg)
		}
	}
	out := strings.Join(segs, "/")
	if strings.HasPrefix(p, "/") {
		out = "/" + out
	}
	if strings.HasSuffix(p, "/") && len(segs) > 0 {
		out += "/"
	}
	return out
}

// info reports what the real store would: S3 the CRC32C it checked on the write, an SSH host nothing.
func (s *Store) info(p string, o *object) storage.ObjectInfo {
	info := storage.ObjectInfo{
		Path:      p,
		Size:      int64(len(o.data)),
		ModTime:   o.modTime,
		Revision:  strconv.FormatInt(o.gen, 10),
		VersionID: strconv.FormatInt(o.gen, 10),
		Mode:      o.mode,
	}
	if !s.host {
		info.Checksums = storage.Checksums{storage.CRC32C: o.sums[storage.CRC32C]}
	}
	return info
}

// conflict reports a write that would put a file where a directory is, or under a file.
func (s *Store) conflict(k string) error {
	if !s.host {
		return nil
	}
	for dir := path.Dir(k); dir != "." && dir != "/"; dir = path.Dir(dir) {
		if _, ok := s.bucket.objects[dir]; ok {
			return errors.New("a parent is a file")
		}
	}
	for other := range s.bucket.objects {
		if strings.HasPrefix(other, k+"/") {
			return errors.New("the path is a directory")
		}
	}
	return nil
}

func (s *Store) Stat(_ context.Context, p string) (storage.ObjectInfo, error) {
	k, err := s.key("stat", p)
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	s.bucket.mu.Lock()
	defer s.bucket.mu.Unlock()
	o, ok := s.bucket.objects[k]
	if !ok {
		return storage.ObjectInfo{}, storage.Wrap(storage.ErrNotFound, "stat", p, errors.New("no such key"))
	}
	return s.info(p, o), nil
}

func (s *Store) List(ctx context.Context, prefix string, opts storage.ListOptions) iter.Seq2[storage.ObjectInfo, error] {
	return func(yield func(storage.ObjectInfo, error) bool) {
		page := opts.PageSize
		if page <= 0 {
			page = 1000
		}
		after := ""
		for {
			if err := ctx.Err(); err != nil {
				yield(storage.ObjectInfo{}, err)
				return
			}
			batch := s.page(prefix, after, page)
			for _, info := range batch {
				// Listings carry no checksums, as no provider listing reliably does.
				info.Checksums = nil
				info.VersionID = ""
				if !yield(info, nil) {
					return
				}
			}
			if len(batch) < page {
				return
			}
			after = batch[len(batch)-1].Path
		}
	}
}

func (s *Store) page(prefix, after string, n int) []storage.ObjectInfo {
	s.bucket.mu.Lock()
	defer s.bucket.mu.Unlock()
	var keys []string
	for k := range s.bucket.objects {
		if !strings.HasPrefix(k, s.prefix) {
			continue
		}
		rel := strings.TrimPrefix(k, s.prefix)
		if strings.HasPrefix(rel, prefix) && rel > after {
			keys = append(keys, rel)
		}
	}
	slices.Sort(keys)
	if len(keys) > n {
		keys = keys[:n]
	}
	out := make([]storage.ObjectInfo, 0, len(keys))
	for _, rel := range keys {
		out = append(out, s.info(rel, s.bucket.objects[s.prefix+rel]))
	}
	return out
}

func (s *Store) NewReader(_ context.Context, p string, opts storage.ReadOptions) (io.ReadCloser, storage.ObjectInfo, error) {
	k, err := s.key("read", p)
	if err != nil {
		return nil, storage.ObjectInfo{}, err
	}
	s.bucket.mu.Lock()
	o, ok := s.bucket.objects[k]
	s.bucket.mu.Unlock()
	if !ok {
		return nil, storage.ObjectInfo{}, storage.Wrap(storage.ErrNotFound, "read", p, errors.New("no such key"))
	}
	data := o.data
	if opts.Offset < 0 || opts.Offset > int64(len(data)) || opts.Length < 0 {
		return nil, storage.ObjectInfo{}, storage.Wrap(storage.ErrInvalid, "read", p, errors.New("range out of bounds"))
	}
	end := int64(len(data))
	if opts.Length > 0 && opts.Offset+opts.Length < end {
		end = opts.Offset + opts.Length
	}
	return io.NopCloser(bytes.NewReader(data[opts.Offset:end])), s.info(p, o), nil
}

func (s *Store) NewWriter(ctx context.Context, p string, opts storage.WriteOptions) (storage.Writer, error) {
	k, err := s.key("write", p)
	if err != nil {
		return nil, err
	}
	if strings.HasSuffix(p, "/") {
		return nil, storage.Wrap(storage.ErrInvalid, "write", p, errors.New("cannot write a directory"))
	}
	if s.host && opts.Size < 0 {
		return nil, storage.Wrap(storage.ErrUnsupported, "write", p, errors.New("the size is needed before the bytes"))
	}
	s.bucket.mu.Lock()
	err = s.conflict(k)
	s.bucket.mu.Unlock()
	if err != nil {
		return nil, storage.Wrap(storage.ErrInvalid, "write", p, err)
	}
	return &writer{ctx: ctx, store: s, key: k, path: p, opts: opts}, nil
}

func (s *Store) Delete(_ context.Context, p string) error {
	k, err := s.key("delete", p)
	if err != nil {
		return err
	}
	s.bucket.mu.Lock()
	defer s.bucket.mu.Unlock()
	delete(s.bucket.objects, k)
	return nil
}

func (s *Store) Close() error { return nil }

// CopyFrom copies between memstore buckets without a stream, standing in for a provider-side copy.
func (s *Store) CopyFrom(ctx context.Context, src storage.Store, srcPath, dstPath string) error {
	other, ok := unwrap(src)
	if !ok {
		return storage.Wrap(storage.ErrUnsupported, "copy", srcPath, errors.New("source is not a memstore"))
	}
	r, _, err := other.NewReader(ctx, srcPath, storage.ReadOptions{})
	if err != nil {
		return err
	}
	data, _ := io.ReadAll(r)
	k, err := s.key("copy", dstPath)
	if err != nil {
		return err
	}
	if _, err := s.commit(k, data, 0); err != nil {
		return storage.Wrap(storage.ErrInvalid, "copy", dstPath, err)
	}
	return nil
}

func unwrap(st storage.Store) (*Store, bool) {
	switch v := st.(type) {
	case *Store:
		return v, true
	case *multipartStore:
		return v.Store, true
	case *HostStore:
		return v.s, true
	}
	return nil, false
}

func (s *Store) commit(k string, data []byte, mode fs.FileMode) (*object, error) {
	s.bucket.mu.Lock()
	defer s.bucket.mu.Unlock()
	if err := s.conflict(k); err != nil {
		return nil, err
	}
	s.bucket.gen++
	o := &object{data: data, modTime: time.Now(), gen: s.bucket.gen, sums: checksums(data), mode: mode}
	s.bucket.objects[k] = o
	return o, nil
}

type writer struct {
	ctx   context.Context
	store *Store
	key   string
	path  string
	opts  storage.WriteOptions
	buf   bytes.Buffer
	done  bool
}

func (w *writer) Write(b []byte) (int, error) {
	if w.done {
		return 0, errors.New("memstore: write after commit or abort")
	}
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	return w.buf.Write(b)
}

func (w *writer) Commit() (storage.ObjectInfo, error) {
	if w.done {
		return storage.ObjectInfo{}, errors.New("memstore: commit after commit or abort")
	}
	w.done = true
	if err := w.ctx.Err(); err != nil {
		return storage.ObjectInfo{}, err
	}
	data := w.buf.Bytes()
	if w.opts.Size >= 0 && int64(len(data)) != w.opts.Size {
		return storage.ObjectInfo{}, storage.Wrap(storage.ErrInvalid, "commit", w.path,
			fmt.Errorf("wrote %d bytes, declared %d", len(data), w.opts.Size))
	}
	sums := checksums(data)
	for algo, want := range w.opts.Checksums {
		if got, ok := sums[algo]; ok && got != want {
			return storage.ObjectInfo{}, storage.Wrap(storage.ErrInvalid, "commit", w.path,
				fmt.Errorf("%s mismatch", algo))
		}
	}
	o, err := w.store.commit(w.key, slices.Clone(data), w.opts.Mode)
	if err != nil {
		return storage.ObjectInfo{}, storage.Wrap(storage.ErrInvalid, "commit", w.path, err)
	}
	return w.store.info(w.path, o), nil
}

func (w *writer) Abort() error {
	w.done = true
	w.buf.Reset()
	return nil
}

// multipartStore adds part uploads with configurable provider limits.
type multipartStore struct {
	*Store
	limits storage.PartLimits
}

func (m *multipartStore) PartLimits() storage.PartLimits { return m.limits }

func (m *multipartStore) NewMultipartWriter(_ context.Context, p string, _ storage.WriteOptions) (storage.PartWriter, error) {
	k, err := m.key("write", p)
	if err != nil {
		return nil, err
	}
	return &partWriter{store: m.Store, limits: m.limits, key: k, path: p, parts: map[int][]byte{}}, nil
}

type partWriter struct {
	store  *Store
	limits storage.PartLimits
	key    string
	path   string

	mu    sync.Mutex
	parts map[int][]byte
	done  bool
}

func (w *partWriter) WritePart(ctx context.Context, n int, r io.Reader, size int64) error {
	if n < 1 || (w.limits.MaxParts > 0 && n > w.limits.MaxParts) {
		return storage.Wrap(storage.ErrInvalid, "write part", w.path, fmt.Errorf("part number %d out of range", n))
	}
	data, err := io.ReadAll(io.LimitReader(r, size+1))
	if err != nil {
		return err
	}
	if int64(len(data)) != size {
		return storage.Wrap(storage.ErrInvalid, "write part", w.path, fmt.Errorf("part %d: got %d bytes, want %d", n, len(data), size))
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return errors.New("memstore: part after commit or abort")
	}
	w.parts[n] = data
	return ctx.Err()
}

func (w *partWriter) Commit(whole storage.Checksums) (storage.ObjectInfo, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done {
		return storage.ObjectInfo{}, errors.New("memstore: commit after commit or abort")
	}
	w.done = true
	numbers := slices.Sorted(maps.Keys(w.parts))
	var buf bytes.Buffer
	for i, n := range numbers {
		if n != i+1 {
			return storage.ObjectInfo{}, storage.Wrap(storage.ErrInvalid, "commit", w.path, fmt.Errorf("missing part %d", i+1))
		}
		if i < len(numbers)-1 && int64(len(w.parts[n])) < w.limits.MinPartSize {
			return storage.ObjectInfo{}, storage.Wrap(storage.ErrInvalid, "commit", w.path, fmt.Errorf("part %d below minimum size", n))
		}
		buf.Write(w.parts[n])
	}
	data := buf.Bytes()
	sums := checksums(data)
	for algo, want := range whole {
		if got, ok := sums[algo]; ok && got != want {
			return storage.ObjectInfo{}, storage.Wrap(storage.ErrInvalid, "commit", w.path, fmt.Errorf("%s mismatch", algo))
		}
	}
	o, err := w.store.commit(w.key, slices.Clone(data), 0)
	if err != nil {
		return storage.ObjectInfo{}, storage.Wrap(storage.ErrInvalid, "commit", w.path, err)
	}
	return w.store.info(w.path, o), nil
}

func (w *partWriter) Abort() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.done = true
	w.parts = nil
	return nil
}

// HostStore has directories and hashes in place, as an SSH host does, and copies nothing server side.
type HostStore struct {
	storage.Store
	s *Store
}

// Hash computes an object's SHA-256, as sha256sum does on a host.
func (h *HostStore) Hash(_ context.Context, p string, algo storage.Algo) (string, error) {
	if algo != storage.SHA256 {
		return "", storage.Wrap(storage.ErrUnsupported, "hash", p, fmt.Errorf("algorithm %s", algo))
	}
	k, err := h.s.key("hash", p)
	if err != nil {
		return "", err
	}
	h.s.bucket.mu.Lock()
	o, ok := h.s.bucket.objects[k]
	h.s.bucket.mu.Unlock()
	if !ok {
		return "", storage.Wrap(storage.ErrNotFound, "hash", p, errors.New("no such file"))
	}
	return o.sums[storage.SHA256], nil
}

// DirExists reports whether a file lies under p.
func (h *HostStore) DirExists(_ context.Context, p string) (bool, error) {
	k, err := h.s.key("stat", p)
	if err != nil {
		return false, err
	}
	k = strings.TrimSuffix(k, "/") + "/"
	h.s.bucket.mu.Lock()
	defer h.s.bucket.mu.Unlock()
	for other := range h.s.bucket.objects {
		if strings.HasPrefix(other, k) {
			return true, nil
		}
	}
	return false, nil
}
