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
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/aws/smithy-go"

	credmodel "github.com/apache/airavata/api/credentials/model"
	"github.com/apache/airavata/internal/storage"
)

// fakeS3 answers the calls a write makes. It takes full-object checksums, and keeps or
// forgets the checksums it is sent as its fields say.
type fakeS3 struct {
	// keepChecksums makes HEAD return the object's CRC32C as FULL_OBJECT.
	keepChecksums bool
	// echoParts makes UploadPart answer with the part's CRC32C.
	echoParts bool
	// completeError, when set, is the error code CompleteMultipartUpload answers.
	completeError string
	// driver, when set, opens the store instead of S3().
	driver *S3Driver

	mu         sync.Mutex
	crc        string
	headModes  []string
	putHeaders []http.Header
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	io.Copy(io.Discard, r.Body)
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.Method == http.MethodPost && q.Has("uploads"):
		w.Write([]byte(`<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><UploadId>u1</UploadId></InitiateMultipartUploadResult>`))
	case r.Method == http.MethodPut && q.Has("partNumber"):
		w.Header().Set("ETag", `"p`+q.Get("partNumber")+`"`)
		if f.echoParts {
			w.Header().Set("X-Amz-Checksum-Crc32c", r.Header.Get("X-Amz-Checksum-Crc32c"))
		}
	case r.Method == http.MethodPut:
		f.putHeaders = append(f.putHeaders, r.Header.Clone())
		f.crc = r.Header.Get("X-Amz-Checksum-Crc32c")
		w.Header().Set("ETag", `"e"`)
	case r.Method == http.MethodPost && q.Has("uploadId") && f.completeError != "":
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte(`<Error><Code>` + f.completeError + `</Code></Error>`))
	case r.Method == http.MethodPost && q.Has("uploadId"):
		f.crc = r.Header.Get("X-Amz-Checksum-Crc32c")
		w.Write([]byte(`<CompleteMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><ETag>"x-2"</ETag></CompleteMultipartUploadResult>`))
	case r.Method == http.MethodHead:
		f.headModes = append(f.headModes, r.Header.Get("X-Amz-Checksum-Mode"))
		w.Header().Set("Content-Length", "10")
		w.Header().Set("ETag", `"e"`)
		w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
		if f.keepChecksums && f.crc != "" {
			w.Header().Set("X-Amz-Checksum-Crc32c", f.crc)
			w.Header().Set("X-Amz-Checksum-Type", "FULL_OBJECT")
		}
	default:
		w.WriteHeader(http.StatusNotImplemented)
	}
}

func (f *fakeS3) open(t *testing.T) storage.Store {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	d := f.driver
	if d == nil {
		d = S3()
	}
	cfg, _ := d.ParseConfig(json.RawMessage(`{"bucket":"b","endpoint":"` + srv.URL + `","forcePathStyle":true}`))
	st, err := d.Open(context.Background(), storage.Target{Config: cfg,
		Secret: credmodel.AWSAccessKey{AccessKeyID: "AKIA", SecretAccessKey: "s"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

func writeStream(t *testing.T, st storage.Store, data string) storage.ObjectInfo {
	t.Helper()
	w, err := st.NewWriter(context.Background(), "k", storage.WriteOptions{Size: int64(len(data))})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Abort()
	io.Copy(w, strings.NewReader(data))
	info, err := w.Commit()
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	return info
}

// A single-stream write reports the checksum the server returns on a checksum-mode HEAD,
// and nothing when the server returns none, never what Airavata hashed itself.
func TestS3StreamCommitReportsOnlyServerChecksums(t *testing.T) {
	kept := &fakeS3{keepChecksums: true}
	info := writeStream(t, kept.open(t), "0123456789")
	if got := info.Checksums[storage.CRC32C]; got != "KAwGng==" {
		t.Errorf("commit CRC32C = %q, want the server's KAwGng==", got)
	}
	if len(kept.headModes) == 0 || kept.headModes[len(kept.headModes)-1] != "ENABLED" {
		t.Errorf("read back with checksum modes %v, want ENABLED", kept.headModes)
	}
	if h := kept.putHeaders[0]; h.Get("X-Amz-Checksum-Crc32c") == "" {
		t.Errorf("the PUT carried no CRC32C for the server to check: %v", h)
	}

	forgot := &fakeS3{}
	if info := writeStream(t, forgot.open(t), "0123456789"); len(info.Checksums) != 0 {
		t.Errorf("commit claimed %v though the server returned none", info.Checksums)
	}
}

// A full-object multipart commit claims the whole-object CRC32C only when the server
// returns it, and checked parts only when the server acknowledged each part's checksum.
func TestS3MultipartCommitReportsOnlyServerChecksums(t *testing.T) {
	for _, tc := range []struct {
		name          string
		fake          *fakeS3
		whole, proved bool
	}{
		{"server keeps checksums", &fakeS3{keepChecksums: true, echoParts: true}, true, true},
		{"server checks parts only", &fakeS3{echoParts: true}, false, true},
		{"server ignores checksums", &fakeS3{}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := tc.fake.open(t)
			w, err := st.(storage.MultipartWriter).NewMultipartWriter(context.Background(), "k", storage.WriteOptions{Size: 10})
			if err != nil {
				t.Fatal(err)
			}
			for n, chunk := range []string{"01234", "56789"} {
				if err := w.WritePart(context.Background(), n+1, strings.NewReader(chunk), 5); err != nil {
					t.Fatalf("part %d: %v", n+1, err)
				}
			}
			info, err := w.Commit(storage.Checksums{storage.CRC32C: "KAwGng=="})
			if err != nil {
				t.Fatalf("commit: %v", err)
			}
			if got := info.Checksums[storage.CRC32C] != ""; got != tc.whole {
				t.Errorf("whole-object CRC32C claimed = %v (%v), want %v", got, info.Checksums, tc.whole)
			}
			if got := w.(storage.PartVerifier).PartsVerified(); got != tc.proved {
				t.Errorf("parts verified = %v, want %v", got, tc.proved)
			}
		})
	}
}

// A signed completion records the server's checksum, never the client's.
func TestS3SignedCompleteRecordsOnlyServerChecksums(t *testing.T) {
	st := (&fakeS3{}).open(t)
	info, err := st.(storage.UploadPlanner).CompleteUpload(context.Background(), storage.UploadRef{Path: "k", UploadID: "u1"},
		[]storage.CompletedPart{{Number: 1, ETag: `"p1"`, Checksums: storage.Checksums{storage.CRC32C: "KAwGng=="}}},
		storage.Checksums{storage.CRC32C: "KAwGng=="})
	if err != nil {
		t.Fatalf("complete: %v", err)
	}
	if len(info.Checksums) != 0 {
		t.Errorf("completion recorded %v, which the server never returned", info.Checksums)
	}
}

// Errors a retry can heal are transient: bytes damaged in flight (BadDigest), a source
// changed since it was stat'ed (PreconditionFailed), or a source read that broke off.
func TestS3CopyRacesAreTransient(t *testing.T) {
	for code, want := range map[string]error{
		"BadDigest": storage.ErrTransient, "PreconditionFailed": storage.ErrTransient,
		"InvalidDigest": storage.ErrInvalid, "InvalidPart": storage.ErrInvalid,
	} {
		if got := classifyS3(&smithy.GenericAPIError{Code: code}); got != want {
			t.Errorf("%s classified %v, want %v", code, got, want)
		}
	}
	st := (&fakeS3{}).open(t)
	w, err := st.(storage.MultipartWriter).NewMultipartWriter(context.Background(), "k", storage.WriteOptions{Size: 10})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Abort()
	reset := io.MultiReader(strings.NewReader("01"), iotest.ErrReader(errors.New("connection reset by peer")))
	if err := w.WritePart(context.Background(), 1, reset, 5); !errors.Is(err, storage.ErrTransient) {
		t.Errorf("part whose source reset = %v, want ErrTransient", err)
	}
	if err := w.WritePart(context.Background(), 1, strings.NewReader("012"), 5); !errors.Is(err, storage.ErrTransient) {
		t.Errorf("part whose source ended early = %v, want ErrTransient", err)
	}
	gone := storage.Wrap(storage.ErrNotFound, "read", "src", errors.New("gone"))
	if err := w.WritePart(context.Background(), 1, iotest.ErrReader(gone), 5); !errors.Is(err, storage.ErrNotFound) {
		t.Errorf("part whose source vanished = %v, want the source's ErrNotFound", err)
	}
}

// A file-backed S3 server (versitygw) refuses a key under a key, or over a prefix; no retry fixes that.
func TestS3PathConflictsAreInvalid(t *testing.T) {
	for _, code := range []string{"ObjectParentIsFile", "ExistingObjectIsDirectory"} {
		if got := classifyS3(&smithy.GenericAPIError{Code: code}); got != storage.ErrInvalid {
			t.Errorf("%s classified %v, want ErrInvalid", code, got)
		}
	}
}

func TestS3SignedCompleteWithAWrongChecksumIsInvalid(t *testing.T) {
	st := (&fakeS3{completeError: "BadDigest"}).open(t)
	_, err := st.(storage.UploadPlanner).CompleteUpload(context.Background(), storage.UploadRef{Path: "k", UploadID: "u1"},
		[]storage.CompletedPart{{Number: 1, ETag: `"p1"`}}, storage.Checksums{storage.CRC32C: "KAwGng=="})
	if !errors.Is(err, storage.ErrInvalid) {
		t.Errorf("complete with a wrong checksum = %v, want ErrInvalid", err)
	}
}
