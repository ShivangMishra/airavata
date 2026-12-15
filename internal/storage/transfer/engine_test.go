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

package transfer

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/memstore"
)

func open(t *testing.T, d *memstore.Driver, bucket string) storage.Store {
	t.Helper()
	st, err := d.Open(context.Background(), storage.Target{Config: memstore.Config{Bucket: bucket}})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return st
}

func randomBytes(n int) []byte {
	b := make([]byte, n)
	rand.Read(b)
	return b
}

func TestPlanMovesNothingInPlaceAndRelaysBetweenReachableStores(t *testing.T) {
	d := memstore.New()
	a, b := open(t, d, "a"), open(t, d, "b")
	tests := []struct {
		name     string
		src, dst Endpoint
		want     Strategy
		wantErr  bool
	}{
		{"same location is in place", Endpoint{Kind: storage.KindSCP, Store: a, Location: "cfg:/w/out"}, Endpoint{Kind: storage.KindSCP, Store: a, Location: "cfg:/w/out"}, InPlace, false},
		{"same provider relays", Endpoint{Kind: memstore.Kind, Store: a}, Endpoint{Kind: memstore.Kind, Store: b}, Relay, false},
		{"different kinds relay", Endpoint{Kind: storage.KindSCP, Store: a}, Endpoint{Kind: memstore.Kind, Store: b}, Relay, false},
		{"unreachable side", Endpoint{Kind: storage.KindSCP, Store: a}, Endpoint{Kind: storage.KindS3}, "", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Plan(tt.src, tt.dst)
			if (err != nil) != tt.wantErr || got != tt.want {
				t.Errorf("Plan = %q, %v; want %q (error %v)", got, err, tt.want, tt.wantErr)
			}
			if tt.wantErr && storage.Classify(err) != storage.ErrUnsupported {
				t.Errorf("Plan error %v is not classed as unsupported", err)
			}
		})
	}
}

func TestPartSizeCoversTheObjectWithinTheProviderLimits(t *testing.T) {
	const gib, tib = int64(1) << 30, int64(1) << 40
	limits := storage.PartLimits{MinPartSize: 5 * mib, MaxParts: 10000, MaxObjectSize: 5 * tib, Threshold: 64 * mib}
	for _, size := range []int64{0, limits.Threshold - 1, limits.Threshold + 1, 100 * gib, tib, 5 * tib} {
		part, n, err := PartSize(size, limits)
		if err != nil {
			t.Fatalf("PartSize(%d): %v", size, err)
		}
		if n > limits.MaxParts || n < 1 {
			t.Errorf("PartSize(%d) = %d parts, outside 1..%d", size, n, limits.MaxParts)
		}
		if part < limits.MinPartSize || part%mib != 0 {
			t.Errorf("PartSize(%d) part size %d is below the minimum or not MiB-aligned", size, part)
		}
		if size > 0 && (int64(n-1)*part >= size || int64(n)*part < size) {
			t.Errorf("PartSize(%d): %d parts of %d do not cover the object exactly once", size, n, part)
		}
	}
	if _, _, err := PartSize(5*tib+1, limits); storage.Classify(err) != storage.ErrUnsupported {
		t.Errorf("an object above the provider maximum: %v, want an unsupported error", err)
	}
	if _, _, err := PartSize(-1, limits); storage.Classify(err) != storage.ErrInvalid {
		t.Errorf("an object of unknown size: %v, want an invalid error", err)
	}
}

func TestCombinedPartCRCsEqualTheWholeObjectCRC(t *testing.T) {
	data := randomBytes(1<<20 + 12345)
	tab := crc32.MakeTable(crc32.Castagnoli)
	want := crc32.Checksum(data, tab)
	for _, cut := range []int{0, 1, 4096, len(data) / 2, len(data) - 1, len(data)} {
		got := crc32cCombine(crc32.Checksum(data[:cut], tab), crc32.Checksum(data[cut:], tab), int64(len(data)-cut))
		if got != want {
			t.Errorf("combine at %d = %08x, want %08x", cut, got, want)
		}
	}
}

// noSums hides the checksums a store reports, standing for a store that proves nothing.
type noSums struct{ storage.Store }

func (s noSums) NewWriter(ctx context.Context, p string, o storage.WriteOptions) (storage.Writer, error) {
	w, err := s.Store.NewWriter(ctx, p, o)
	return noSumsWriter{w}, err
}

type noSumsWriter struct{ storage.Writer }

func (w noSumsWriter) Commit() (storage.ObjectInfo, error) {
	info, err := w.Writer.Commit()
	info.Checksums = nil
	return info, err
}

// needsSize refuses a write whose size is unknown, as SCP does.
type needsSize struct {
	storage.Store
	writes atomic.Int32
}

func (s *needsSize) NewWriter(ctx context.Context, p string, o storage.WriteOptions) (storage.Writer, error) {
	if o.Size < 0 {
		return nil, storage.Wrap(storage.ErrUnsupported, "write", p, errors.New("size required"))
	}
	s.writes.Add(1)
	return s.Store.NewWriter(ctx, p, o)
}

// refusesMidStream accepts a first chunk and then reports the write unsupported, as some S3-compatible servers do.
type refusesMidStream struct{ storage.Store }

func (s refusesMidStream) NewWriter(ctx context.Context, p string, o storage.WriteOptions) (storage.Writer, error) {
	w, err := s.Store.NewWriter(ctx, p, o)
	return &midStreamWriter{Writer: w}, err
}

type midStreamWriter struct {
	storage.Writer
	wrote bool
}

func (w *midStreamWriter) Write(b []byte) (int, error) {
	if w.wrote {
		return 0, storage.Wrap(storage.ErrUnsupported, "write", "", errors.New("not implemented"))
	}
	w.wrote = true
	return w.Writer.Write(b)
}

func TestCopyObjectRecordsWhatWasProven(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	d.Bucket("src").Put("in/data", []byte("payload"))
	src, dst := open(t, d, "src"), open(t, d, "dst")

	res, err := NewEngine(Limits{}).CopyObject(ctx, src, "in/data", dst, "out/data")
	if err != nil {
		t.Fatalf("copy: %v", err)
	}
	if res.Verification != VerifiedChecksum || res.SHA256 == "" || res.Mode != ModeStream {
		t.Errorf("result = %+v, want a streamed relay proven by checksum", res)
	}

	res, err = NewEngine(Limits{}).CopyObject(ctx, src, "in/data", noSums{dst}, "out/size-only")
	if err != nil || res.Verification != VerifiedSizeOnly {
		t.Errorf("store without checksums: %v, %v; want SIZE_ONLY", res.Verification, err)
	}
	res, err = NewEngine(Limits{Readback: true}).CopyObject(ctx, src, "in/data", noSums{dst}, "out/readback")
	if err != nil || res.Verification != VerifiedChecksum {
		t.Errorf("readback: %v, %v; want CHECKSUM", res.Verification, err)
	}
	if _, err := NewEngine(Limits{RequireChecksum: true}).CopyObject(ctx, src, "in/data", noSums{dst}, "out/required"); err == nil {
		t.Error("a size-only transfer succeeded although a checksum is required")
	}
	if _, ok := d.Bucket("dst").Get("out/required"); ok {
		t.Error("an unproven object was left at the destination")
	}

	if _, err := NewEngine(Limits{MaxBytes: 3}).CopyObject(ctx, src, "in/data", dst, "out/big"); err == nil {
		t.Error("an object over AIRAVATA_RELAY_MAX_BYTES was relayed")
	}
}

// Only a checksum the destination proved is recorded; a size-only transfer still knows the hash it read.
func TestOnlyAProvenChecksumIsOneToRecord(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	d.Bucket("src").Put("in", []byte("payload"))
	src, dst := open(t, d, "src"), open(t, d, "dst")
	res, err := NewEngine(Limits{}).CopyObject(ctx, src, "in", noSums{dst}, "size-only")
	if err != nil {
		t.Fatal(err)
	}
	if res.Verification != VerifiedSizeOnly || res.Checksum() != "" || !strings.HasPrefix(res.Observed(), "sha256:") {
		t.Errorf("size-only copy: %s, checksum %q, observed %q; want no checksum to record", res.Verification, res.Checksum(), res.Observed())
	}
	res, err = NewEngine(Limits{}).CopyObject(ctx, src, "in", dst, "proven")
	if err != nil {
		t.Fatal(err)
	}
	if res.Verification != VerifiedChecksum || res.Checksum() != res.Observed() || res.Checksum() == "" {
		t.Errorf("proven copy: %s, checksum %q", res.Verification, res.Checksum())
	}
}

// A large object is relayed in parallel parts, and the destination checks the CRC assembled from them.
func TestCopyObjectRelaysLargeObjectsInParts(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	data := randomBytes(5*mib + mib/2)
	d.Bucket("src").Put("big", data)
	dstDriver := memstore.New()
	dstDriver.Limits = &storage.PartLimits{MinPartSize: mib, MaxParts: 4, MaxObjectSize: 64 * mib, Threshold: 2 * mib}

	res, err := NewEngine(Limits{Parallelism: 3}).CopyObject(ctx, open(t, d, "src"), "big", open(t, dstDriver, "dst"), "big")
	if err != nil {
		t.Fatalf("copy: %v", err)
	}
	got, _ := dstDriver.Bucket("dst").Get("big")
	if !bytes.Equal(got, data) {
		t.Fatalf("assembled object differs")
	}
	if res.Verification != VerifiedChecksum || res.CRC32C == "" {
		t.Errorf("result = %+v, want CHECKSUM by the combined crc32c", res)
	}
}

// partsOnly hides a part writer's whole-object checksums and says whether the provider checked each part.
type partsOnly struct {
	storage.MultipartWriter
	checked *bool
}

func (s partsOnly) NewMultipartWriter(ctx context.Context, p string, o storage.WriteOptions) (storage.PartWriter, error) {
	w, err := s.MultipartWriter.NewMultipartWriter(ctx, p, o)
	if s.checked == nil {
		return partsOnlyWriter{w}, err
	}
	return verifiedParts{partsOnlyWriter{w}, *s.checked}, err
}

type partsOnlyWriter struct{ storage.PartWriter }

func (w partsOnlyWriter) Commit(whole storage.Checksums) (storage.ObjectInfo, error) {
	info, err := w.PartWriter.Commit(whole)
	info.Checksums = nil
	return info, err
}

type verifiedParts struct {
	partsOnlyWriter
	checked bool
}

func (w verifiedParts) PartsVerified() bool { return w.checked }

// A part relay claims PART_CHECKSUMS only when every part was checked, and SIZE_ONLY when nothing was.
func TestCopyPartsClaimsOnlyWhatTheDestinationProved(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	d.Bucket("src").Put("big", randomBytes(3*mib))
	dstDriver := memstore.New()
	dstDriver.Limits = &storage.PartLimits{MinPartSize: mib, MaxParts: 4, MaxObjectSize: 64 * mib, Threshold: 2 * mib}
	yes, no := true, false
	for _, tc := range []struct {
		name    string
		checked *bool
		want    Verification
	}{
		{"parts checked", &yes, VerifiedPartChecksums},
		{"parts not checked", &no, VerifiedSizeOnly},
		{"cannot tell", nil, VerifiedSizeOnly},
	} {
		dst := open(t, dstDriver, "dst").(storage.MultipartWriter)
		wrapped := struct {
			storage.Store
			partsOnly
		}{dst.(storage.Store), partsOnly{dst, tc.checked}}
		res, err := NewEngine(Limits{}).CopyObject(ctx, open(t, d, "src"), "big", wrapped, "big-"+tc.name)
		if err != nil || res.Verification != tc.want {
			t.Errorf("%s: %v, %v; want %s", tc.name, res.Verification, err, tc.want)
		}
	}
}

// breaksParts serves every ranged read after the first broken by cut.
type breaksParts struct {
	storage.Store
	cut  func(io.Reader) io.Reader
	once sync.Once
}

func (s *breaksParts) NewReader(ctx context.Context, p string, o storage.ReadOptions) (io.ReadCloser, storage.ObjectInfo, error) {
	r, info, err := s.Store.NewReader(ctx, p, o)
	first := false
	s.once.Do(func() { first = true })
	if err != nil || first {
		return r, info, err
	}
	return io.NopCloser(s.cut(r)), info, nil
}

// A part whose source read fails or ends early is transient, whatever the destination makes of the short body.
func TestCopyPartsBlamesABrokenSourceAsTransient(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	d.Bucket("src").Put("big", randomBytes(3*mib))
	dstDriver := memstore.New()
	dstDriver.Limits = &storage.PartLimits{MinPartSize: mib, MaxParts: 4, MaxObjectSize: 64 * mib, Threshold: 2 * mib}
	for name, cut := range map[string]func(io.Reader) io.Reader{
		"short": func(r io.Reader) io.Reader { return io.LimitReader(r, 10) },
		"reset": func(r io.Reader) io.Reader { return io.MultiReader(io.LimitReader(r, 10), errReader{}) },
	} {
		src := &breaksParts{Store: open(t, d, "src"), cut: cut}
		_, err := NewEngine(Limits{Parallelism: 1}).CopyObject(ctx, src, "big", open(t, dstDriver, "dst"), "big")
		if !errors.Is(err, storage.ErrTransient) {
			t.Errorf("%s source: %v, want ErrTransient", name, err)
		}
	}
}

// countsOpens counts the readers opened on a store.
type countsOpens struct {
	storage.Store
	opens atomic.Int32
}

func (s *countsOpens) NewReader(ctx context.Context, p string, o storage.ReadOptions) (io.ReadCloser, storage.ObjectInfo, error) {
	s.opens.Add(1)
	return s.Store.NewReader(ctx, p, o)
}

// opensAtWrite records how many source readers were open as each write began, before it read a byte.
type opensAtWrite struct {
	storage.Store
	mw  storage.MultipartWriter
	src *countsOpens
	mu  sync.Mutex
	got []int32
}

func (s *opensAtWrite) note() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.got = append(s.got, s.src.opens.Load())
}

func (s *opensAtWrite) NewWriter(ctx context.Context, p string, o storage.WriteOptions) (storage.Writer, error) {
	s.note()
	return s.Store.NewWriter(ctx, p, o)
}

func (s *opensAtWrite) PartLimits() storage.PartLimits { return s.mw.PartLimits() }

func (s *opensAtWrite) NewMultipartWriter(ctx context.Context, p string, o storage.WriteOptions) (storage.PartWriter, error) {
	w, err := s.mw.NewMultipartWriter(ctx, p, o)
	return &opensAtPart{PartWriter: w, s: s}, err
}

type opensAtPart struct {
	storage.PartWriter
	s *opensAtWrite
}

func (w *opensAtPart) WritePart(ctx context.Context, n int, r io.Reader, size int64) error {
	w.s.note()
	return w.PartWriter.WritePart(ctx, n, r, size)
}

// A stream or a part opens its source only once the destination reads, so a waiting write holds no source.
func TestRelaysOpenTheSourceOnlyWhenTheDestinationReads(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	d.Bucket("src").Put("small", []byte("small object"))
	d.Bucket("src").Put("big", randomBytes(3*mib))
	dstDriver := memstore.New()
	dstDriver.Limits = &storage.PartLimits{MinPartSize: mib, MaxParts: 4, MaxObjectSize: 64 * mib, Threshold: 2 * mib}
	inner := open(t, dstDriver, "dst")

	src := &countsOpens{Store: open(t, d, "src")}
	dst := &opensAtWrite{Store: inner, mw: inner.(storage.MultipartWriter), src: src}
	if _, err := NewEngine(Limits{}).CopyObject(ctx, src, "small", dst, "small"); err != nil {
		t.Fatal(err)
	}
	if len(dst.got) != 1 || dst.got[0] != 0 {
		t.Errorf("readers open when the stream's writer opened = %v, want [0]", dst.got)
	}

	src = &countsOpens{Store: open(t, d, "src")}
	dst = &opensAtWrite{Store: inner, mw: inner.(storage.MultipartWriter), src: src}
	if _, err := NewEngine(Limits{Parallelism: 1}).CopyObject(ctx, src, "big", dst, "big"); err != nil {
		t.Fatal(err)
	}
	if want := []int32{0, 1, 2}; !slices.Equal(dst.got, want) {
		t.Errorf("readers open as each part began = %v, want %v", dst.got, want)
	}
}

// rewritesAfterFirstRead replaces the object with same-size content once its first part is read.
type rewritesAfterFirstRead struct {
	storage.Store
	rewrite func()
	once    sync.Once
}

func (s *rewritesAfterFirstRead) NewReader(ctx context.Context, p string, o storage.ReadOptions) (io.ReadCloser, storage.ObjectInfo, error) {
	r, info, err := s.Store.NewReader(ctx, p, o)
	s.once.Do(s.rewrite)
	return r, info, err
}

// A source rewritten while its parts are copied fails the copy rather than assembling a mixed object.
func TestCopyObjectRefusesASourceChangedMidCopy(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	d.Bucket("src").Put("big", randomBytes(5*mib))
	dstDriver := memstore.New()
	dstDriver.Limits = &storage.PartLimits{MinPartSize: mib, MaxParts: 8, MaxObjectSize: 64 * mib, Threshold: 2 * mib}
	src := &rewritesAfterFirstRead{Store: open(t, d, "src"), rewrite: func() { d.Bucket("src").Put("big", randomBytes(5*mib)) }}

	_, err := NewEngine(Limits{Parallelism: 1}).CopyObject(ctx, src, "big", open(t, dstDriver, "dst"), "big")
	if !errors.Is(err, storage.ErrTransient) {
		t.Fatalf("copy of a source changed mid-copy = %v, want ErrTransient", err)
	}
	if _, ok := dstDriver.Bucket("dst").Get("big"); ok {
		t.Error("a mixed object was left at the destination")
	}
}

func spoolFiles(t *testing.T, dir string) int {
	t.Helper()
	entries, _ := os.ReadDir(dir)
	n := 0
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), spoolPattern) {
			n++
		}
	}
	return n
}

// An upload of unknown length streams where it can, spools where the size is needed, and leaves no spool file.
func TestUploadChoosesSpoolOnlyWhenStreamingCannotWork(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	dir := t.TempDir()
	e := NewEngine(Limits{SpoolDir: dir, SpoolMemBytes: 16, SpoolMaxBytes: 1024})

	res, err := e.Upload(ctx, strings.NewReader("streamed"), -1, open(t, d, "b"), "a")
	if err != nil || res.Mode != ModeStream {
		t.Errorf("unknown size to a store that accepts it: %+v, %v; want STREAM", res, err)
	}
	strict := &needsSize{Store: open(t, d, "b")}
	res, err = e.Upload(ctx, strings.NewReader("known size"), 10, strict, "b")
	if err != nil || res.Mode != ModeStream {
		t.Errorf("known size: %+v, %v; want STREAM", res, err)
	}
	body := strings.Repeat("x", 100)
	res, err = e.Upload(ctx, strings.NewReader(body), -1, strict, "c")
	if err != nil || res.Mode != ModeSpool || res.Bytes != 100 {
		t.Errorf("unknown size to a store that needs it: %+v, %v; want SPOOL", res, err)
	}
	if got, _ := d.Bucket("b").Get("c"); string(got) != body {
		t.Errorf("spooled upload wrote %d bytes", len(got))
	}
	if _, err := e.Upload(ctx, strings.NewReader(strings.Repeat("y", 2000)), -1, strict, "d"); err == nil {
		t.Error("a spool over AIRAVATA_RELAY_SPOOL_MAX_BYTES succeeded")
	} else if _, ok := IsTooLarge(err); !ok {
		t.Errorf("oversized spool error = %v, want TooLargeError", err)
	}
	if _, ok := d.Bucket("b").Get("d"); ok {
		t.Error("an oversized upload left an object")
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	e.Upload(cctx, strings.NewReader(body), -1, strict, "e")
	if n := spoolFiles(t, dir); n != 0 {
		t.Errorf("%d spool files remain", n)
	}
}

// A store that refuses after reading part of the body fails the upload; spooling the rest would truncate it.
func TestUploadDoesNotSpoolAPartlyReadBody(t *testing.T) {
	d := memstore.New()
	e := NewEngine(Limits{SpoolDir: t.TempDir(), SpoolMaxBytes: 1 << 20})
	body := io.MultiReader(strings.NewReader("first chunk "), strings.NewReader("second chunk"))
	res, err := e.Upload(context.Background(), body, -1, refusesMidStream{open(t, d, "b")}, "obj")
	if !errors.Is(err, storage.ErrUnsupported) {
		t.Errorf("upload = %+v, %v; want the store's ErrUnsupported", res, err)
	}
	if got, ok := d.Bucket("b").Get("obj"); ok {
		t.Errorf("a truncated object was stored: %q", got)
	}
}

// With one relay slot, a second task waits for the first and both succeed.
func TestRelayLimitsMakeTasksWait(t *testing.T) {
	e := NewEngine(Limits{MaxTransfers: 1})
	release := make(chan struct{})
	started := make(chan struct{})
	var order []int
	var mu sync.Mutex
	var wg sync.WaitGroup
	wg.Go(func() {
		e.RunTask(context.Background(), func() error {
			close(started)
			<-release
			mu.Lock()
			order = append(order, 1)
			mu.Unlock()
			return nil
		})
	})
	<-started
	wg.Go(func() {
		e.RunTask(context.Background(), func() error {
			mu.Lock()
			order = append(order, 2)
			mu.Unlock()
			return nil
		})
	})
	time.Sleep(50 * time.Millisecond)
	mu.Lock()
	early := len(order)
	mu.Unlock()
	if early != 0 {
		t.Fatal("the second task ran while the first held the only slot")
	}
	close(release)
	wg.Wait()
	if len(order) != 2 || order[0] != 1 {
		t.Errorf("order = %v, want [1 2]", order)
	}
}

type memJournal struct {
	mu      sync.Mutex
	entries map[string]Entry
}

func (j *memJournal) Completed(context.Context) (map[string]Entry, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	out := make(map[string]Entry, len(j.entries))
	for k, v := range j.entries {
		out[k] = v
	}
	return out, nil
}

func (j *memJournal) Record(_ context.Context, e Entry) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.entries[e.Path] = e
	return nil
}

// A retried tree copy skips verified objects from a listing alone and recopies one whose destination changed.
func TestCopyTreeIsIdempotent(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	for _, name := range []string{"a", "b", "sub/c", "sub/d", "e"} {
		d.Bucket("src").Put("dir/"+name, []byte("content of "+name))
	}
	dst := &needsSize{Store: open(t, d, "dst")}
	journal := &memJournal{entries: map[string]Entry{}}
	e := NewEngine(Limits{Parallelism: 2})

	first, err := e.CopyTree(ctx, open(t, d, "src"), "dir/", dst, "out/", journal, nil)
	if err != nil {
		t.Fatalf("first copy: %v", err)
	}
	if first.Objects != 5 || first.Skipped != 0 || first.Verification != VerifiedChecksum || first.ManifestDigest == "" {
		t.Errorf("first = %+v", first)
	}
	writes := dst.writes.Load()

	second, err := e.CopyTree(ctx, open(t, d, "src"), "dir/", dst, "out/", journal, nil)
	if err != nil {
		t.Fatalf("second copy: %v", err)
	}
	if second.Skipped != 5 || dst.writes.Load() != writes || second.ManifestDigest != first.ManifestDigest {
		t.Errorf("second = %+v with %d new writes; want every object skipped", second, dst.writes.Load()-writes)
	}

	d.Bucket("dst").Put("out/sub/c", []byte("tampered"))
	third, err := e.CopyTree(ctx, open(t, d, "src"), "dir/", dst, "out/", journal, nil)
	if err != nil {
		t.Fatalf("third copy: %v", err)
	}
	if third.Skipped != 4 {
		t.Errorf("third skipped %d, want 4 (the changed object is recopied)", third.Skipped)
	}
	if got, _ := d.Bucket("dst").Get("out/sub/c"); string(got) != "content of sub/c" {
		t.Errorf("changed object = %q, want it recopied", got)
	}
}

// A retry recopies an object whose source changed since it was journaled, though the old copy is unchanged.
func TestRetriedTreeCopyRecopiesAChangedSource(t *testing.T) {
	ctx := context.Background()
	s3, work := memstore.New(), memstore.NewHost()
	s3.Bucket("data").Put("in/a.txt", []byte("version-1"))
	s3.Bucket("data").Put("in/b.txt", []byte("unchanged"))
	src, dst := open(t, s3, "data"), open(t, work, "scratch")
	e := NewEngine(Limits{SpoolDir: t.TempDir()})
	journal := &memJournal{entries: map[string]Entry{}}

	if _, err := e.CopyTree(ctx, src, "in/", dst, "work/input/", journal, nil); err != nil {
		t.Fatalf("first attempt: %v", err)
	}
	s3.Bucket("data").Put("in/a.txt", []byte("version-2, rewritten"))
	res, err := e.CopyTree(ctx, src, "in/", dst, "work/input/", journal, nil)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if got, _ := work.Bucket("scratch").Get("work/input/a.txt"); string(got) != "version-2, rewritten" {
		t.Errorf("retry kept %q of a changed source", got)
	}
	if res.Skipped != 1 {
		t.Errorf("retry skipped %d, want 1 (only the unchanged object)", res.Skipped)
	}
}

// A journal row written before source revisions were kept never lets a retry skip.
func TestRetryOverAJournalWithoutSourceRevisionRecopies(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	d.Bucket("src").Put("dir/a", []byte("a"))
	journal := &memJournal{entries: map[string]Entry{}}
	e := NewEngine(Limits{})
	if _, err := e.CopyTree(ctx, open(t, d, "src"), "dir/", open(t, d, "dst"), "out/", journal, nil); err != nil {
		t.Fatal(err)
	}
	a := journal.entries["a"]
	a.SourceSize, a.SourceRevision = 0, ""
	journal.entries["a"] = a
	res, err := e.CopyTree(ctx, open(t, d, "src"), "dir/", open(t, d, "dst"), "out/", journal, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Skipped != 0 {
		t.Errorf("skipped %d over a legacy journal row, want 0", res.Skipped)
	}
}

// failAfter fails reads of one object part way through.
type failAfter struct {
	storage.Store
	bad string
}

func (f failAfter) NewReader(ctx context.Context, p string, o storage.ReadOptions) (io.ReadCloser, storage.ObjectInfo, error) {
	r, info, err := f.Store.NewReader(ctx, p, o)
	if err != nil || p != f.bad {
		return r, info, err
	}
	return io.NopCloser(io.MultiReader(io.LimitReader(r, 2), errReader{})), info, nil
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("connection reset") }

// A tree's verification is the weakest over all its objects, including those a retry skipped.
func TestCopyTreeVerificationCoversSkippedObjects(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	for _, name := range []string{"a", "b", "c"} {
		d.Bucket("src").Put("dir/"+name, []byte("content of "+name))
	}
	src, dst := open(t, d, "src"), open(t, d, "dst")
	journal := &memJournal{entries: map[string]Entry{}}
	e := NewEngine(Limits{})
	copyTree := func() TreeResult {
		t.Helper()
		res, err := e.CopyTree(ctx, src, "dir/", dst, "out/", journal, nil)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	if res := copyTree(); res.Verification != VerifiedChecksum || journal.entries["a"].Verification != VerifiedChecksum {
		t.Fatalf("first copy = %+v, journal %+v", res, journal.entries)
	}
	if res := copyTree(); res.Skipped != 3 || res.Verification != VerifiedChecksum {
		t.Errorf("retry skipping objects proven by checksum = %+v, want CHECKSUM", res)
	}

	b := journal.entries["b"]
	b.Verification = VerifiedSizeOnly
	journal.entries["b"] = b
	d.Bucket("dst").Put("out/c", []byte("changed"))
	if res := copyTree(); res.Skipped != 2 || res.Verification != VerifiedSizeOnly {
		t.Errorf("retry skipping an object proven by size only = %+v, want SIZE_ONLY", res)
	}

	for p, entry := range journal.entries {
		entry.Verification = ""
		journal.entries[p] = entry
	}
	if res := copyTree(); res.Skipped != 3 || res.Verification != VerifiedSizeOnly {
		t.Errorf("retry over a journal that predates levels = %+v, want SIZE_ONLY", res)
	}
}

func TestCopyTreeFailureLeavesNoTruncatedObject(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	d.Bucket("src").Put("dir/ok", []byte("fine"))
	d.Bucket("src").Put("dir/bad", []byte("will fail"))
	src := failAfter{Store: open(t, d, "src"), bad: "dir/bad"}
	_, err := NewEngine(Limits{}).CopyTree(ctx, src, "dir/", open(t, d, "dst"), "out/", &memJournal{entries: map[string]Entry{}}, nil)
	if err == nil {
		t.Fatal("tree copy with a failing source succeeded")
	}
	if _, ok := d.Bucket("dst").Get("out/bad"); ok {
		t.Error("a truncated object was committed")
	}
}

// committedCount counts objects committed through it.
type committedCount struct {
	storage.Store
	n atomic.Int64
}

func (c *committedCount) NewWriter(ctx context.Context, p string, o storage.WriteOptions) (storage.Writer, error) {
	w, err := c.Store.NewWriter(ctx, p, o)
	if err != nil {
		return nil, err
	}
	return countedWriter{w, &c.n}, nil
}

type countedWriter struct {
	storage.Writer
	n *atomic.Int64
}

func (w countedWriter) Commit() (storage.ObjectInfo, error) {
	info, err := w.Writer.Commit()
	if err == nil {
		w.n.Add(1)
	}
	return info, err
}

// Recording progress is a database write: while one is slow, the other workers keep copying.
func TestTreeCopyKeepsCopyingWhileProgressIsRecorded(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	for _, k := range []string{"a", "b", "c", "d", "e", "f"} {
		d.Bucket("src").Put("dir/"+k, []byte(k))
	}
	dst := &committedCount{Store: open(t, d, "dst")}
	var once sync.Once
	var sawAll atomic.Bool
	progress := func(Progress) {
		once.Do(func() {
			for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
				if dst.n.Load() == 6 {
					sawAll.Store(true)
					return
				}
			}
		})
	}
	e := NewEngine(Limits{Parallelism: 2, ProgressInterval: time.Nanosecond})
	if _, err := e.CopyTree(ctx, open(t, d, "src"), "dir/", dst, "out/", &memJournal{entries: map[string]Entry{}}, progress); err != nil {
		t.Fatal(err)
	}
	if !sawAll.Load() {
		t.Errorf("copying stalled while progress was recorded: %d of 6 objects committed", dst.n.Load())
	}
}

// countsStats counts Stat calls on a store.
type countsStats struct {
	storage.Store
	stats atomic.Int64
}

func (s *countsStats) Stat(ctx context.Context, p string) (storage.ObjectInfo, error) {
	s.stats.Add(1)
	return s.Store.Stat(ctx, p)
}

// A tree copy moves each object from its listing entry: no source Stat per object, and the file's mode survives.
func TestCopyTreeStatsNoSourceObject(t *testing.T) {
	d := memstore.NewHost()
	d.Bucket("src").Put("dir/a", []byte("a"))
	d.Bucket("src").PutMode("dir/run.sh", []byte("#!/bin/sh"), 0o755)
	src := &countsStats{Store: open(t, d, "src")}
	e := NewEngine(Limits{})
	if _, err := e.CopyTree(context.Background(), src, "dir/", open(t, d, "dst"), "out/", &memJournal{entries: map[string]Entry{}}, nil); err != nil {
		t.Fatal(err)
	}
	if n := src.stats.Load(); n != 0 {
		t.Errorf("tree copy stat'ed the source %d times, want none", n)
	}
	if info, err := open(t, d, "dst").Stat(context.Background(), "out/run.sh"); err != nil || info.Mode != 0o755 {
		t.Errorf("copied script = %+v, %v; want mode 755", info, err)
	}
}

// digests stands for a writer that hashed the stream itself.
type digests struct{ storage.Store }

func (s digests) NewWriter(ctx context.Context, p string, o storage.WriteOptions) (storage.Writer, error) {
	w, err := s.Store.NewWriter(ctx, p, o)
	return digestsWriter{noSumsWriter{w}}, err
}

type digestsWriter struct{ noSumsWriter }

func (digestsWriter) Digests() storage.Checksums {
	return storage.Checksums{storage.SHA256: "sha-from-writer", storage.CRC32C: "crc-from-writer"}
}

// The engine records a writer's own digests rather than hashing every byte a second time.
func TestWriteTakesTheWritersDigests(t *testing.T) {
	d := memstore.New()
	d.Bucket("src").Put("a", []byte("abc"))
	res, err := NewEngine(Limits{}).CopyObject(context.Background(), open(t, d, "src"), "a", digests{open(t, d, "dst")}, "a")
	if err != nil {
		t.Fatal(err)
	}
	if res.SHA256 != "sha-from-writer" || res.CRC32C != "crc-from-writer" {
		t.Errorf("result digests = %q, %q; want the writer's", res.SHA256, res.CRC32C)
	}
}

// copier stands for a store that copies server-side: refusing with err, or making a corrupt copy.
type copier struct {
	storage.Store
	err     error
	corrupt bool
	calls   atomic.Int32
	writes  atomic.Int32
}

func (c *copier) CopyFrom(ctx context.Context, src storage.Store, from storage.ObjectInfo, p string, _ int) (storage.ObjectInfo, error) {
	c.calls.Add(1)
	if c.err != nil {
		return storage.ObjectInfo{}, c.err
	}
	r, _, err := src.NewReader(ctx, from.Path, storage.ReadOptions{})
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	data, _ := io.ReadAll(r)
	r.Close()
	if c.corrupt {
		data[0] ^= 1
	}
	w, _ := c.Store.NewWriter(ctx, p, storage.WriteOptions{Size: int64(len(data))})
	w.Write(data)
	return w.Commit()
}

func (c *copier) NewWriter(ctx context.Context, p string, o storage.WriteOptions) (storage.Writer, error) {
	c.writes.Add(1)
	return c.Store.NewWriter(ctx, p, o)
}

// A destination that copies server-side does so, proved against the source's checksum.
func TestCopyObjectCopiesServerSide(t *testing.T) {
	d := memstore.New()
	d.Bucket("src").Put("a", []byte("abc"))
	dst := &copier{Store: open(t, d, "dst")}
	res, err := NewEngine(Limits{}).CopyObject(context.Background(), open(t, d, "src"), "a", dst, "b")
	if err != nil {
		t.Fatal(err)
	}
	if !res.ServerCopy || res.Verification != VerifiedChecksum || dst.writes.Load() != 0 {
		t.Errorf("result %+v with %d relayed writes; want a proved server copy", res, dst.writes.Load())
	}
}

// A refused or unprovable server copy falls back to a relay, which still delivers the right bytes.
func TestServerCopyFallsBackToARelay(t *testing.T) {
	for name, dst := range map[string]func(storage.Store) *copier{
		"refused": func(s storage.Store) *copier {
			return &copier{Store: s, err: storage.Wrap(storage.ErrPermission, "copy", "b", errors.New("AccessDenied"))}
		},
		"unprovable": func(s storage.Store) *copier { return &copier{Store: s, corrupt: true} },
	} {
		d := memstore.New()
		d.Bucket("src").Put("a", []byte("abc"))
		c := dst(open(t, d, "dst"))
		res, err := NewEngine(Limits{}).CopyObject(context.Background(), open(t, d, "src"), "a", c, "b")
		got, _ := d.Bucket("dst").Get("b")
		if err != nil || res.ServerCopy || string(got) != "abc" || c.writes.Load() != 1 {
			t.Errorf("%s: %+v, %v, holding %q after %d writes; want one relay of abc", name, res, err, got, c.writes.Load())
		}
	}
}

// A tree asks a destination that refuses server copies only once.
func TestCopyTreeStopsAskingForServerCopyAfterARefusal(t *testing.T) {
	d := memstore.New()
	for _, k := range []string{"a", "b", "c"} {
		d.Bucket("src").Put("dir/"+k, []byte(k))
	}
	dst := &copier{Store: open(t, d, "dst"), err: storage.Wrap(storage.ErrUnsupported, "copy", "", errors.New("another endpoint"))}
	if _, err := NewEngine(Limits{Parallelism: 1}).CopyTree(context.Background(), open(t, d, "src"), "dir/", dst, "out/",
		&memJournal{entries: map[string]Entry{}}, nil); err != nil {
		t.Fatal(err)
	}
	if n := dst.calls.Load(); n != 1 {
		t.Errorf("asked for a server copy %d times, want 1", n)
	}
}

// memUploads is the upload journal a retried copy keeps between attempts.
type memUploads struct {
	mu      sync.Mutex
	uploads map[string]Upload
	last    bool
}

func (j *memUploads) Upload(_ context.Context, p string) (Upload, bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	u, ok := j.uploads[p]
	return u, ok, nil
}

func (j *memUploads) StartUpload(_ context.Context, u Upload) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	u.Parts = map[int]PartRecord{}
	j.uploads[u.Path] = u
	return nil
}

func (j *memUploads) RecordPart(_ context.Context, p string, part PartRecord) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.uploads[p].Parts[part.Number] = part
	return nil
}

func (j *memUploads) EndUpload(_ context.Context, p string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	delete(j.uploads, p)
	return nil
}

func (j *memUploads) Kept(context.Context) ([]Upload, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	out := make([]Upload, 0, len(j.uploads))
	for _, u := range j.uploads {
		out = append(out, u)
	}
	return out, nil
}

func (j *memUploads) KeepFailed() bool { return !j.last }

// failsFrom fails every ranged read from offset on, as a source dropping out mid-transfer does.
type failsFrom struct {
	storage.Store
	offset int64
	reads  atomic.Int32
}

func (s *failsFrom) NewReader(ctx context.Context, p string, o storage.ReadOptions) (io.ReadCloser, storage.ObjectInfo, error) {
	s.reads.Add(1)
	if s.offset >= 0 && o.Offset >= s.offset {
		return nil, storage.ObjectInfo{}, storage.Wrap(storage.ErrTransient, "read", p, errors.New("connection reset"))
	}
	return s.Store.NewReader(ctx, p, o)
}

func resumable(t *testing.T) (*memstore.Driver, *memstore.Driver, []byte) {
	t.Helper()
	src := memstore.New()
	data := randomBytes(5 * mib)
	src.Bucket("src").Put("big", data)
	dst := memstore.New()
	dst.Limits = &storage.PartLimits{MinPartSize: mib, MaxParts: 10, MaxObjectSize: 64 * mib, Threshold: 2 * mib}
	return src, dst, data
}

// A retry of a large object sends only the parts the kept upload is missing.
func TestRetriedLargeObjectResumesFromItsParts(t *testing.T) {
	ctx := context.Background()
	srcD, dstD, data := resumable(t)
	uploads := &memUploads{uploads: map[string]Upload{}}
	e := NewEngine(Limits{Parallelism: 1})
	src := &failsFrom{Store: open(t, srcD, "src"), offset: 3 * mib}
	if _, err := e.CopyObjectResumable(ctx, src, "big", open(t, dstD, "dst"), "big", uploads); !errors.Is(err, storage.ErrTransient) {
		t.Fatalf("first attempt = %v, want the transient source failure", err)
	}
	if n := dstD.Bucket("dst").Uploads(); n != 1 || len(uploads.uploads["big"].Parts) != 3 {
		t.Fatalf("after the failure: %d uploads open, %d parts recorded; want the upload kept with 3 parts", n, len(uploads.uploads["big"].Parts))
	}
	src.offset = -1
	src.reads.Store(0)
	res, err := e.CopyObjectResumable(ctx, src, "big", open(t, dstD, "dst"), "big", uploads)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if got, _ := dstD.Bucket("dst").Get("big"); !bytes.Equal(got, data) || res.Verification != VerifiedChecksum {
		t.Errorf("retry assembled %d bytes verified %s, want the object proved by checksum", len(got), res.Verification)
	}
	if n := src.reads.Load(); n != 2 {
		t.Errorf("retry read %d parts, want only the 2 missing", n)
	}
	if dstD.Bucket("dst").Uploads() != 0 || len(uploads.uploads) != 0 {
		t.Error("the completed upload is still kept")
	}
}

// A kept upload is dropped, and every part sent again, when the source changed or the upload is too old.
func TestKeptUploadIsRestartedWhenItNoLongerFits(t *testing.T) {
	ctx := context.Background()
	for name, spoil := range map[string]func(u *Upload){
		"source changed": func(u *Upload) { u.SourceRevision = "older" },
		"too old":        func(u *Upload) { u.Started = time.Now().Add(-maxUploadAge - time.Hour) },
	} {
		srcD, dstD, _ := resumable(t)
		uploads := &memUploads{uploads: map[string]Upload{}}
		e := NewEngine(Limits{Parallelism: 1})
		src := &failsFrom{Store: open(t, srcD, "src"), offset: 3 * mib}
		e.CopyObjectResumable(ctx, src, "big", open(t, dstD, "dst"), "big", uploads)
		u := uploads.uploads["big"]
		spoil(&u)
		uploads.uploads["big"] = u
		src.offset = -1
		src.reads.Store(0)
		if _, err := e.CopyObjectResumable(ctx, src, "big", open(t, dstD, "dst"), "big", uploads); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if n := src.reads.Load(); n != 5 || dstD.Bucket("dst").Uploads() != 0 {
			t.Errorf("%s: read %d parts with %d uploads left open; want all 5 sent and the old upload aborted", name, n, dstD.Bucket("dst").Uploads())
		}
	}
}

// The last attempt, or an error no retry can fix, aborts the upload instead of keeping it.
func TestFinalFailureAbortsTheKeptUpload(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		last bool
		err  error
	}{
		"last attempt":    {true, storage.Wrap(storage.ErrTransient, "read", "big", errors.New("reset"))},
		"permanent error": {false, storage.Wrap(storage.ErrPermission, "read", "big", errors.New("denied"))},
	} {
		srcD, dstD, _ := resumable(t)
		uploads := &memUploads{uploads: map[string]Upload{}, last: tc.last}
		src := &failsWith{Store: open(t, srcD, "src"), offset: 3 * mib, err: tc.err}
		if _, err := NewEngine(Limits{Parallelism: 1}).CopyObjectResumable(ctx, src, "big", open(t, dstD, "dst"), "big", uploads); err == nil {
			t.Fatalf("%s: copy succeeded", name)
		}
		if n := dstD.Bucket("dst").Uploads(); n != 0 || len(uploads.uploads) != 0 {
			t.Errorf("%s: %d uploads open, %d kept; want the upload aborted and forgotten", name, n, len(uploads.uploads))
		}
	}
}

// failsWith fails ranged reads from offset on with err.
type failsWith struct {
	storage.Store
	offset int64
	err    error
}

func (s *failsWith) NewReader(ctx context.Context, p string, o storage.ReadOptions) (io.ReadCloser, storage.ObjectInfo, error) {
	if o.Offset >= s.offset {
		return nil, storage.ObjectInfo{}, s.err
	}
	return s.Store.NewReader(ctx, p, o)
}

// A transfer over a byte limit is refused as invalid, so it is not retried.
func TestTransferOverALimitIsPermanent(t *testing.T) {
	ctx := context.Background()
	d := memstore.New()
	dst := open(t, d, "dst")
	_, err := NewEngine(Limits{MaxBytes: 3}).Upload(ctx, strings.NewReader("too long"), 8, dst, "a")
	if _, ok := IsTooLarge(err); !ok || storage.Classify(err) != storage.ErrInvalid {
		t.Errorf("upload over the limit: %v, want a too-large invalid error", err)
	}
	_, err = NewEngine(Limits{MaxBytes: 3}).Upload(ctx, strings.NewReader("too long"), -1, dst, "b")
	if _, ok := IsTooLarge(err); !ok || storage.Classify(err) != storage.ErrInvalid {
		t.Errorf("unsized upload over the limit: %v, want a too-large invalid error", err)
	}
	if keys := d.Bucket("dst").Keys(); len(keys) != 0 {
		t.Errorf("refused uploads left %v", keys)
	}
}

// The spool cap holds even when it is below the size kept in memory.
func TestSpoolCapBelowTheMemoryThresholdIsEnforced(t *testing.T) {
	d := memstore.NewHost()
	e := NewEngine(Limits{SpoolDir: t.TempDir(), SpoolMaxBytes: 4, SpoolMemBytes: mib})
	_, err := e.Upload(context.Background(), strings.NewReader("ten bytes!"), -1, open(t, d, "dst"), "a")
	if _, ok := IsTooLarge(err); !ok {
		t.Errorf("spooling 10 bytes under a 4-byte cap: %v, want a too-large error", err)
	}
	if keys := d.Bucket("dst").Keys(); len(keys) != 0 {
		t.Errorf("refused upload left %v", keys)
	}
}

// A host without sha256sum proves only the size, so a required checksum fails permanently and the copy is removed.
func TestRequiredChecksumTheDestinationCannotProveIsPermanent(t *testing.T) {
	src, host := memstore.New(), memstore.NewHost()
	src.Bucket("src").Put("a", []byte("abc"))
	host.HashErr = storage.Wrap(storage.ErrUnsupported, "hash", "a", errors.New("no sha256sum"))
	_, err := NewEngine(Limits{RequireChecksum: true}).CopyObject(context.Background(), open(t, src, "src"), "a", open(t, host, "dst"), "a")
	if storage.Classify(err) != storage.ErrUnsupported {
		t.Errorf("copy = %v, want an unsupported error", err)
	}
	if _, ok := host.Bucket("dst").Get("a"); ok {
		t.Error("an unproven copy was left at the destination")
	}
}

// A server copy of an object the provider holds no checksum for is relayed instead when a checksum is required.
func TestUnprovableServerCopyIsRelayedWhenAChecksumIsRequired(t *testing.T) {
	d := memstore.New()
	d.ServerCopy = true
	d.Bucket("src").PutUnhashed("a", []byte("abc"))
	res, err := NewEngine(Limits{RequireChecksum: true}).CopyObject(context.Background(), open(t, d, "src"), "a", open(t, d, "dst"), "b")
	got, _ := d.Bucket("dst").Get("b")
	if err != nil || res.ServerCopy || res.Verification != VerifiedChecksum || string(got) != "abc" {
		t.Errorf("copy = %+v, %v, holding %q; want a proved relay of abc", res, err, got)
	}
}

// A copy whose hash or read-back fails after the commit is removed, not left unverified.
func TestVerificationFailureAfterCommitLeavesNoObject(t *testing.T) {
	for name, set := range map[string]func(*memstore.Driver) Limits{
		"hash fails": func(d *memstore.Driver) Limits {
			d.HashErr = storage.Wrap(storage.ErrTransient, "hash", "a", errors.New("connection lost"))
			return Limits{}
		},
		"read-back fails": func(d *memstore.Driver) Limits {
			d.HashErr = storage.Wrap(storage.ErrUnsupported, "hash", "a", errors.New("no sha256sum"))
			d.ReadErr = storage.Wrap(storage.ErrPermission, "read", "a", errors.New("write-only credential"))
			return Limits{Readback: true}
		},
	} {
		src, host := memstore.New(), memstore.NewHost()
		src.Bucket("src").Put("a", []byte("abc"))
		limits := set(host)
		if _, err := NewEngine(limits).CopyObject(context.Background(), open(t, src, "src"), "a", open(t, host, "dst"), "a"); err == nil {
			t.Errorf("%s: copy succeeded", name)
		}
		if _, ok := host.Bucket("dst").Get("a"); ok {
			t.Errorf("%s: an unverified copy was left at the destination", name)
		}
	}
}

// A tree prefix names a directory: "dir" copies dir/ and never a sibling such as dir2/.
func TestCopyTreePrefixMatchesOnlyItsDirectory(t *testing.T) {
	d := memstore.New()
	d.Bucket("src").Put("dir/a", []byte("a"))
	d.Bucket("src").Put("dir2/b", []byte("b"))
	_, err := NewEngine(Limits{}).CopyTree(context.Background(), open(t, d, "src"), "dir", open(t, d, "dst"), "out",
		&memJournal{entries: map[string]Entry{}}, nil)
	if keys := d.Bucket("dst").Keys(); err != nil || !slices.Equal(keys, []string{"out/a"}) {
		t.Errorf("copy = %v, destination holds %v; want only out/a", err, keys)
	}
}
