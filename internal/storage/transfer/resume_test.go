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
	"errors"
	"io"
	"testing"

	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/memstore"
)

// faultyParts is a resumable destination whose resumes, resumed parts or commits fail as a provider's can.
type faultyParts struct {
	storage.Store
	resumeErr      error
	resumedPartErr error
	commitFailures int
}

func (f *faultyParts) inner() storage.ResumableMultipartWriter {
	return f.Store.(storage.ResumableMultipartWriter)
}

func (f *faultyParts) PartLimits() storage.PartLimits { return f.inner().PartLimits() }

func (f *faultyParts) NewMultipartWriter(ctx context.Context, p string, o storage.WriteOptions) (storage.PartWriter, error) {
	pw, err := f.inner().NewMultipartWriter(ctx, p, o)
	if err != nil {
		return nil, err
	}
	return &faultyWriter{ResumablePartWriter: pw.(storage.ResumablePartWriter), f: f}, nil
}

func (f *faultyParts) ResumeMultipartWriter(ctx context.Context, p, id string) (storage.ResumablePartWriter, []storage.UploadedPart, error) {
	if f.resumeErr != nil {
		return nil, nil, f.resumeErr
	}
	rpw, held, err := f.inner().ResumeMultipartWriter(ctx, p, id)
	if err != nil {
		return nil, nil, err
	}
	return &faultyWriter{ResumablePartWriter: rpw, f: f, resumed: true}, held, nil
}

func (f *faultyParts) AbortMultipartUpload(ctx context.Context, p, id string) error {
	return f.inner().AbortMultipartUpload(ctx, p, id)
}

type faultyWriter struct {
	storage.ResumablePartWriter
	f       *faultyParts
	resumed bool
}

func (w *faultyWriter) WritePart(ctx context.Context, n int, r io.Reader, size int64) error {
	if w.resumed && w.f.resumedPartErr != nil {
		return w.f.resumedPartErr
	}
	return w.ResumablePartWriter.WritePart(ctx, n, r, size)
}

func (w *faultyWriter) Commit(whole storage.Checksums) (storage.ObjectInfo, error) {
	if w.f.commitFailures > 0 {
		w.f.commitFailures--
		return storage.ObjectInfo{}, storage.Wrap(storage.ErrTransient, "commit", "big", errors.New("InternalError"))
	}
	return w.ResumablePartWriter.Commit(whole)
}

// keptAfterAFailure runs a first attempt that fails after 3 of 5 parts, keeping the upload.
func keptAfterAFailure(t *testing.T) (*failsFrom, *memstore.Driver, *faultyParts, *memUploads, []byte) {
	t.Helper()
	srcD, dstD, data := resumable(t)
	uploads := &memUploads{uploads: map[string]Upload{}}
	src := &failsFrom{Store: open(t, srcD, "src"), offset: 3 * mib}
	dst := &faultyParts{Store: open(t, dstD, "dst")}
	if _, err := NewEngine(Limits{Parallelism: 1}).CopyObjectResumable(context.Background(), src, "big", dst, "big", uploads); !errors.Is(err, storage.ErrTransient) {
		t.Fatalf("first attempt = %v, want the transient source failure", err)
	}
	if len(uploads.uploads["big"].Parts) != 3 || dstD.Bucket("dst").Uploads() != 1 {
		t.Fatalf("first attempt kept %d parts in %d uploads, want 3 in 1", len(uploads.uploads["big"].Parts), dstD.Bucket("dst").Uploads())
	}
	src.offset = -1
	src.reads.Store(0)
	return src, dstD, dst, uploads, data
}

// A kept upload that cannot be reopened, as when the credential may not list its parts, is aborted and the object sent afresh.
func TestUnresumableUploadIsAbortedAndRestarted(t *testing.T) {
	src, dstD, dst, uploads, data := keptAfterAFailure(t)
	dst.resumeErr = storage.Wrap(storage.ErrPermission, "resume", "big", errors.New("AccessDenied"))
	if _, err := NewEngine(Limits{Parallelism: 1}).CopyObjectResumable(context.Background(), src, "big", dst, "big", uploads); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if got, _ := dstD.Bucket("dst").Get("big"); !bytes.Equal(got, data) {
		t.Errorf("retry wrote %d bytes, want the whole object", len(got))
	}
	if n := dstD.Bucket("dst").Uploads(); n != 0 || len(uploads.uploads) != 0 {
		t.Errorf("%d uploads open and %d kept after the retry, want the unresumable one aborted", n, len(uploads.uploads))
	}
}

// A resume that fails for a while keeps the upload for the next attempt.
func TestTransientResumeFailureKeepsTheUpload(t *testing.T) {
	src, dstD, dst, uploads, _ := keptAfterAFailure(t)
	dst.resumeErr = storage.Wrap(storage.ErrTransient, "resume", "big", errors.New("SlowDown"))
	if _, err := NewEngine(Limits{Parallelism: 1}).CopyObjectResumable(context.Background(), src, "big", dst, "big", uploads); !errors.Is(err, storage.ErrTransient) {
		t.Fatalf("retry = %v, want the transient resume failure", err)
	}
	if dstD.Bucket("dst").Uploads() != 1 || len(uploads.uploads["big"].Parts) != 3 {
		t.Error("a transient resume failure dropped the kept upload")
	}
}

// An upload the provider expired while it was being resumed is started again within the attempt.
func TestUploadGoneMidResumeIsStartedAgain(t *testing.T) {
	src, dstD, dst, uploads, data := keptAfterAFailure(t)
	dst.resumedPartErr = storage.Wrap(storage.ErrNotFound, "write part", "big", errors.New("NoSuchUpload"))
	if _, err := NewEngine(Limits{Parallelism: 1}).CopyObjectResumable(context.Background(), src, "big", dst, "big", uploads); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if got, _ := dstD.Bucket("dst").Get("big"); !bytes.Equal(got, data) {
		t.Errorf("retry wrote %d bytes, want the whole object", len(got))
	}
	if n := dstD.Bucket("dst").Uploads(); n != 0 || len(uploads.uploads) != 0 {
		t.Errorf("%d uploads open and %d kept, want none", n, len(uploads.uploads))
	}
}

// A completion that fails for a while keeps the upload, so the next attempt only completes it.
func TestTransientCommitFailureKeepsTheUpload(t *testing.T) {
	ctx := context.Background()
	srcD, dstD, data := resumable(t)
	uploads := &memUploads{uploads: map[string]Upload{}}
	src := &failsFrom{Store: open(t, srcD, "src"), offset: -1}
	dst := &faultyParts{Store: open(t, dstD, "dst"), commitFailures: 1}
	e := NewEngine(Limits{Parallelism: 1})
	if _, err := e.CopyObjectResumable(ctx, src, "big", dst, "big", uploads); !errors.Is(err, storage.ErrTransient) {
		t.Fatalf("first attempt = %v, want the transient commit failure", err)
	}
	if dstD.Bucket("dst").Uploads() != 1 || len(uploads.uploads["big"].Parts) != 5 {
		t.Fatalf("after a transient commit failure: %d uploads open, %d parts kept; want 1 with all 5", dstD.Bucket("dst").Uploads(), len(uploads.uploads["big"].Parts))
	}
	src.reads.Store(0)
	if _, err := e.CopyObjectResumable(ctx, src, "big", dst, "big", uploads); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if got, _ := dstD.Bucket("dst").Get("big"); !bytes.Equal(got, data) || src.reads.Load() != 0 {
		t.Errorf("retry read %d parts and wrote %d bytes, want no part sent again and the whole object", src.reads.Load(), len(got))
	}
}

// A kept part whose journaled CRC-32C differs from the provider's is sent again rather than trusted.
func TestKeptPartWithAnotherChecksumIsSentAgain(t *testing.T) {
	src, dstD, dst, uploads, data := keptAfterAFailure(t)
	u := uploads.uploads["big"]
	rec := u.Parts[2]
	rec.CRC32C = encodeCRC32C(0x12345678)
	u.Parts[2] = rec
	if _, err := NewEngine(Limits{Parallelism: 1}).CopyObjectResumable(context.Background(), src, "big", dst, "big", uploads); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if got, _ := dstD.Bucket("dst").Get("big"); !bytes.Equal(got, data) || src.reads.Load() != 3 {
		t.Errorf("retry read %d parts and wrote %d bytes, want the 2 missing and part 2 again", src.reads.Load(), len(got))
	}
}

// treeUploads is the journal of a retried tree copy: its verified objects and its kept uploads.
type treeUploads struct {
	memJournal
	*memUploads
}

// The last attempt aborts every upload still kept, including ones for objects it never reached.
func TestLastAttemptAbortsEveryKeptUpload(t *testing.T) {
	ctx := context.Background()
	for _, tree := range []bool{false, true} {
		srcD, dstD, data := resumable(t)
		srcD.Bucket("src").Put("in/a", data)
		srcD.Bucket("src").Put("in/b", data)
		dst := open(t, dstD, "dst")
		pw, err := dst.(storage.MultipartWriter).NewMultipartWriter(ctx, "out/b", storage.WriteOptions{Size: int64(len(data))})
		if err != nil {
			t.Fatal(err)
		}
		pw.(storage.ResumablePartWriter).Detach()
		uploads := &memUploads{uploads: map[string]Upload{"out/b": {Path: "out/b", UploadID: pw.(storage.ResumablePartWriter).UploadID(),
			Parts: map[int]PartRecord{}}}, last: true}
		src := &failsWith{Store: open(t, srcD, "src"), offset: 0, err: storage.Wrap(storage.ErrPermission, "read", "in/a", errors.New("denied"))}
		e := NewEngine(Limits{Parallelism: 1})
		if tree {
			_, err = e.CopyTree(ctx, src, "in/", dst, "out/", &treeUploads{memJournal{entries: map[string]Entry{}}, uploads}, nil)
		} else {
			_, err = e.CopyObjectResumable(ctx, src, "in/a", dst, "out/a", uploads)
		}
		if err == nil {
			t.Fatalf("tree %v: copy succeeded", tree)
		}
		if n := dstD.Bucket("dst").Uploads(); n != 0 || len(uploads.uploads) != 0 {
			t.Errorf("tree %v: %d uploads open and %d kept after the last attempt, want every one aborted", tree, n, len(uploads.uploads))
		}
	}
}

// A kept upload that no longer fits the source is aborted by its id, without listing its parts.
func TestStaleKeptUploadIsAbortedWithoutListingItsParts(t *testing.T) {
	src, dstD, dst, uploads, data := keptAfterAFailure(t)
	u := uploads.uploads["big"]
	u.SourceRevision = "an older revision"
	uploads.uploads["big"] = u
	dst.resumeErr = storage.Wrap(storage.ErrTransient, "resume", "big", errors.New("SlowDown"))
	if _, err := NewEngine(Limits{Parallelism: 1}).CopyObjectResumable(context.Background(), src, "big", dst, "big", uploads); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if got, _ := dstD.Bucket("dst").Get("big"); !bytes.Equal(got, data) {
		t.Errorf("retry wrote %d bytes, want the whole object", len(got))
	}
	if n := dstD.Bucket("dst").Uploads(); n != 0 || len(uploads.uploads) != 0 {
		t.Errorf("%d uploads open and %d kept, want the stale one aborted", n, len(uploads.uploads))
	}
}
