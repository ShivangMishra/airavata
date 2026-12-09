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
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	credmodel "github.com/apache/airavata/api/credentials/model"
	"github.com/apache/airavata/internal/storage"
)

// bucketS3 is an in-memory S3 that keeps objects and multipart uploads, and records requests.
type bucketS3 struct {
	mu       sync.Mutex
	objects  map[string][]byte
	parts    map[string][]byte
	uploads  int
	aborted  int
	puts     int
	inFlight int
	maxParts int
	complete http.Header
	gets     []http.Header
	// errCode, when set, is what every request but HEAD answers with errStatus.
	errCode   string
	errStatus int
	// partDelay holds each part, so parallel parts overlap.
	partDelay time.Duration
}

func (b *bucketS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	key := strings.TrimPrefix(r.URL.Path, "/b/")
	body, _ := io.ReadAll(r.Body)
	if b.errCode != "" && r.Method != http.MethodHead {
		w.WriteHeader(b.errStatus)
		w.Write([]byte(`<Error><Code>` + b.errCode + `</Code><Message>secret-ish provider text https://internal.example/acct-42</Message></Error>`))
		return
	}
	switch {
	case r.Method == http.MethodGet && q.Get("list-type") == "2":
		b.list(w, q)
	case r.Method == http.MethodPost && q.Has("uploads"):
		b.mu.Lock()
		b.uploads++
		b.mu.Unlock()
		w.Write([]byte(`<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>`))
	case r.Method == http.MethodPut && q.Has("partNumber"):
		b.mu.Lock()
		b.inFlight++
		b.maxParts = max(b.maxParts, b.inFlight)
		b.parts[q.Get("partNumber")] = body
		b.mu.Unlock()
		time.Sleep(b.partDelay)
		b.mu.Lock()
		b.inFlight--
		b.mu.Unlock()
		w.Header().Set("ETag", `"p`+q.Get("partNumber")+`"`)
	case r.Method == http.MethodPost && q.Has("uploadId"):
		b.mu.Lock()
		b.complete = r.Header.Clone()
		var all []byte
		for n := 1; ; n++ {
			p, ok := b.parts[itoa(n)]
			if !ok {
				break
			}
			all = append(all, p...)
		}
		b.objects[key] = all
		b.mu.Unlock()
		w.Write([]byte(`<CompleteMultipartUploadResult><ETag>"x-2"</ETag></CompleteMultipartUploadResult>`))
	case r.Method == http.MethodDelete && q.Has("uploadId"):
		b.mu.Lock()
		b.aborted++
		b.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPut:
		b.mu.Lock()
		b.puts++
		b.objects[key] = body
		b.mu.Unlock()
		w.Header().Set("ETag", `"e"`)
	case r.Method == http.MethodHead || r.Method == http.MethodGet:
		b.mu.Lock()
		data, ok := b.objects[key]
		if r.Method == http.MethodGet {
			b.gets = append(b.gets, r.Header.Clone())
		}
		b.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("ETag", `"e"`)
		w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
		w.Header().Set("Content-Length", itoa(len(data)))
		if r.Method == http.MethodGet {
			w.Write(data)
		}
	default:
		w.WriteHeader(http.StatusNotImplemented)
	}
}

func (b *bucketS3) list(w http.ResponseWriter, q map[string][]string) {
	prefix, delim := first(q["prefix"]), first(q["delimiter"])
	b.mu.Lock()
	keys := make([]string, 0, len(b.objects))
	for k := range b.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	b.mu.Unlock()
	slices.Sort(keys)
	var out strings.Builder
	out.WriteString(`<ListBucketResult><IsTruncated>false</IsTruncated>`)
	seen := map[string]bool{}
	for _, k := range keys {
		if delim != "" {
			if i := strings.Index(k[len(prefix):], delim); i >= 0 {
				cp := k[:len(prefix)+i+1]
				if !seen[cp] {
					seen[cp] = true
					out.WriteString(`<CommonPrefixes><Prefix>` + cp + `</Prefix></CommonPrefixes>`)
				}
				continue
			}
		}
		out.WriteString(`<Contents><Key>` + k + `</Key><Size>1</Size><ETag>"e"</ETag></Contents>`)
	}
	out.WriteString(`</ListBucketResult>`)
	w.Write([]byte(out.String()))
}

func first(v []string) string {
	if len(v) == 0 {
		return ""
	}
	return v[0]
}

func itoa(n int) string { return strconv.Itoa(n) }

func (b *bucketS3) open(t *testing.T, d *S3Driver) storage.Store {
	t.Helper()
	if b.objects == nil {
		b.objects = map[string][]byte{}
	}
	b.parts = map[string][]byte{}
	srv := httptest.NewServer(b)
	t.Cleanup(srv.Close)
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

func crc32cOf(b []byte) string {
	return base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint32(nil, crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli))))
}

// Folder markers ("Create folder" in the AWS console) are neither listed nor browsed as objects.
func TestS3FolderMarkersAreNotObjects(t *testing.T) {
	b := &bucketS3{objects: map[string][]byte{"in/": nil, "in/a": {1}, "in/sub/": nil, "in/sub/b": {2}}}
	st := b.open(t, nil)
	var listed []string
	for o, err := range st.List(context.Background(), "in/", storage.ListOptions{}) {
		if err != nil {
			t.Fatal(err)
		}
		listed = append(listed, o.Path)
	}
	if want := []string{"in/a", "in/sub/b"}; !slices.Equal(listed, want) {
		t.Errorf("List = %v, want %v", listed, want)
	}
	page, err := st.(storage.Browser).Browse(context.Background(), "in/", storage.BrowseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var objs []string
	for _, o := range page.Objects {
		objs = append(objs, o.Path)
	}
	if !slices.Equal(objs, []string{"in/a"}) || !slices.Equal(page.Prefixes, []string{"in/sub/"}) {
		t.Errorf("Browse = objects %v, prefixes %v; want [in/a], [in/sub/]", objs, page.Prefixes)
	}
}

// Keys the Go CDK used to refuse, to avoid escaping them, are stored exactly as named.
func TestS3KeysAreStoredAsNamed(t *testing.T) {
	b := &bucketS3{}
	st := b.open(t, nil)
	for _, k := range []string{"run__0x2f/out", "data../x"} {
		w, err := st.NewWriter(context.Background(), k, storage.WriteOptions{Size: 1})
		if err != nil {
			t.Fatalf("%s: %v", k, err)
		}
		w.Write([]byte("x"))
		if _, err := w.Commit(); err != nil {
			t.Fatalf("%s: %v", k, err)
		}
		if _, ok := b.objects[k]; !ok {
			t.Errorf("%s was stored as %v", k, b.objects)
		}
	}
}

// Archived objects and buckets in another region fail permanently, with a reason the user can act on.
func TestS3ArchivedAndWrongRegionAreClassified(t *testing.T) {
	for code, want := range map[string]string{
		"InvalidObjectState": "archived",
		"PermanentRedirect":  "another region",
	} {
		b := &bucketS3{objects: map[string][]byte{"k": {1}}, errCode: code, errStatus: http.StatusForbidden}
		if code == "PermanentRedirect" {
			b.errStatus = http.StatusMovedPermanently
		}
		st := b.open(t, nil)
		_, _, err := st.NewReader(context.Background(), "k", storage.ReadOptions{})
		var why storage.Reason
		if !errors.Is(err, storage.ErrInvalid) || !errors.As(err, &why) || !strings.Contains(string(why), want) {
			t.Errorf("%s: %v, want ErrInvalid saying %q", code, err, want)
		}
	}
}

// An error no class covers names the S3 code, never the provider's message.
func TestS3UnclassifiedErrorsHideProviderText(t *testing.T) {
	b := &bucketS3{errCode: "WeirdVendorError", errStatus: http.StatusConflict}
	st := b.open(t, nil)
	var err error
	for _, err = range st.List(context.Background(), "", storage.ListOptions{}) {
	}
	if err == nil || storage.Classify(err) != nil {
		t.Fatalf("List = %v, want an unclassified error", err)
	}
	if msg := err.Error(); strings.Contains(msg, "internal.example") || strings.Contains(msg, "provider text") || !strings.Contains(msg, "WeirdVendorError") {
		t.Errorf("error message %q leaks provider text or drops the code", msg)
	}
}

// A ranged read asks for exactly the bytes wanted, pinned to the revision it stat'ed.
func TestS3RangedReadIsPinned(t *testing.T) {
	b := &bucketS3{objects: map[string][]byte{"k": []byte("0123456789")}}
	st := b.open(t, nil)
	for _, tc := range []struct {
		opts storage.ReadOptions
		rng  string
	}{
		{storage.ReadOptions{Offset: 2, Length: 3}, "bytes=2-4"},
		{storage.ReadOptions{Offset: 7}, "bytes=7-"},
	} {
		r, _, err := st.NewReader(context.Background(), "k", tc.opts)
		if err != nil {
			t.Fatal(err)
		}
		r.Close()
		got := b.gets[len(b.gets)-1]
		if got.Get("Range") != tc.rng || got.Get("If-Match") != `"e"` {
			t.Errorf("read %+v sent Range %q If-Match %q, want %q and the stat'ed ETag", tc.opts, got.Get("Range"), got.Get("If-Match"), tc.rng)
		}
	}
}

func stream(t *testing.T, st storage.Store, key string, size int64, data []byte) (storage.ObjectInfo, error) {
	t.Helper()
	w, err := st.NewWriter(context.Background(), key, storage.WriteOptions{Size: size})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Abort()
	if _, err := w.Write(data); err != nil {
		return storage.ObjectInfo{}, err
	}
	return w.Commit()
}

// A stream goes up as one PUT below the threshold and in parallel parts from it, whole either way.
func TestS3StreamsSwitchToPartsAtTheThreshold(t *testing.T) {
	const threshold = 16 << 20
	for _, tc := range []struct {
		name  string
		size  int
		known bool
		parts bool
	}{
		{"empty", 0, true, false},
		{"empty, size unknown", 0, false, false},
		{"just under", threshold - 1, false, false},
		{"exactly the threshold", threshold, false, true},
		{"one past, size known", threshold + 1, true, true},
		{"several parts, size unknown", 5*8<<20 + 3, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := S3()
			SetMultipartThreshold(d, threshold)
			b := &bucketS3{partDelay: 20 * time.Millisecond}
			st := b.open(t, d)
			data := make([]byte, tc.size)
			for i := range data {
				data[i] = byte(i * 7)
			}
			size := int64(-1)
			if tc.known {
				size = int64(tc.size)
			}
			if _, err := stream(t, st, "k", size, data); err != nil {
				t.Fatal(err)
			}
			if got, ok := b.objects["k"]; !ok || string(got) != string(data) {
				t.Fatalf("stored %d bytes (present %v), want %d", len(got), ok, len(data))
			}
			if multipart := b.uploads > 0; multipart != tc.parts || (!tc.parts && b.puts != 1) {
				t.Errorf("multipart %v with %d PUTs, want multipart %v", multipart, b.puts, tc.parts)
			}
			if tc.parts {
				if got := b.complete.Get("X-Amz-Checksum-Crc32c"); got != crc32cOf(data) {
					t.Errorf("completion checksum %q, want the stream's full-object CRC32C", got)
				}
				if tc.size > 2*8<<20 && b.maxParts < 2 {
					t.Errorf("parts went up one at a time")
				}
			}
			if !budgetFree(d) {
				t.Error("the stream kept budget after it committed")
			}
		})
	}
}

func budgetFree(d *S3Driver) bool {
	if !d.budget.sem.TryAcquire(d.budget.max) {
		return false
	}
	d.budget.sem.Release(d.budget.max)
	return true
}

// Cancelling a stream's context mid-upload publishes nothing and aborts its multipart upload.
func TestS3CancelledStreamPublishesNothing(t *testing.T) {
	d := S3()
	SetMultipartThreshold(d, 16<<20)
	b := &bucketS3{}
	st := b.open(t, d)
	ctx, cancel := context.WithCancel(context.Background())
	w, err := st.NewWriter(ctx, "k", storage.WriteOptions{Size: -1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(make([]byte, 17<<20)); err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := w.Commit(); err == nil {
		t.Fatal("a cancelled stream committed")
	}
	if _, ok := b.objects["k"]; ok || b.aborted != 1 {
		t.Errorf("object present %v, aborts %d; want none and one", ok, b.aborted)
	}
	if !budgetFree(d) {
		t.Error("the stream kept budget after it was cancelled")
	}
}

// The part size, threshold and concurrency an operator sets are the ones a stream uses.
func TestS3OptionsShapeStreams(t *testing.T) {
	d := S3With(S3Options{MultipartThreshold: 6 << 20, PartSize: 6 << 20, PartConcurrency: 2})
	b := &bucketS3{partDelay: 20 * time.Millisecond}
	st := b.open(t, d)
	data := make([]byte, 6*6<<20+1)
	if _, err := stream(t, st, "big", -1, data); err != nil {
		t.Fatal(err)
	}
	if b.uploads != 1 || len(b.parts) != 7 || len(b.parts["1"]) != 6<<20 {
		t.Errorf("uploads %d, parts %d, first part %d bytes; want 1, 7 and 6 MiB", b.uploads, len(b.parts), len(b.parts["1"]))
	}
	if b.maxParts > 2 {
		t.Errorf("%d parts went up at once, want at most 2", b.maxParts)
	}
	if got := st.(storage.MultipartWriter).PartLimits(); got.Threshold != 6<<20 || got.MinPartSize != 6<<20 {
		t.Errorf("PartLimits = %+v, want the configured threshold and part size", got)
	}
	b.uploads = 0
	if _, err := stream(t, st, "small", -1, make([]byte, 5<<20)); err != nil {
		t.Fatal(err)
	}
	if b.uploads != 0 {
		t.Error("an upload below the configured threshold went up in parts")
	}
}
