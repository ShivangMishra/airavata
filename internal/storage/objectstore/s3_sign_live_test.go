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

package objectstore_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/objectstore"
)

func send(t *testing.T, r storage.SignedRequest, body []byte) *http.Response {
	t.Helper()
	req, err := http.NewRequest(r.Method, r.URL, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for name, values := range r.Headers {
		if strings.EqualFold(name, "Content-Length") {
			continue
		}
		req.Header[name] = values
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func TestS3SignedSinglePutAndGet(t *testing.T) {
	d, target := liveS3(t, `,"prefix":"signed"`)
	ctx := context.Background()
	st, err := d.Open(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("signed content\n")
	sum := sha256.Sum256(data)
	plan, err := st.(storage.UploadPlanner).PlanUpload(ctx, "a/obj", int64(len(data)), storage.Checksums{storage.SHA256: hex.EncodeToString(sum[:])}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Kind != storage.UploadSinglePut || plan.Put == nil {
		t.Fatalf("plan = %+v", plan)
	}
	if resp := send(t, *plan.Put, []byte("tampered content")); resp.StatusCode < 400 {
		t.Errorf("a body that does not match the signed checksum was accepted: %d", resp.StatusCode)
	}
	if resp := send(t, *plan.Put, data); resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("signed PUT: %d %s", resp.StatusCode, body)
	}
	info, err := st.Stat(ctx, "a/obj")
	if err != nil || info.Size != int64(len(data)) {
		t.Fatalf("stat = %+v, %v", info, err)
	}

	get, err := st.(storage.Signer).SignGet(ctx, "a/obj", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(get.URL, "/signed/a/obj") {
		t.Errorf("signed GET escaped the prefix: %s", get.URL)
	}
	resp := send(t, get, nil)
	if body, _ := io.ReadAll(resp.Body); resp.StatusCode != http.StatusOK || !bytes.Equal(body, data) {
		t.Errorf("signed GET: %d %q", resp.StatusCode, body)
	}
	if _, err := st.(storage.Signer).SignGet(ctx, "../escape", time.Minute); storage.Classify(err) != storage.ErrInvalid {
		t.Errorf("signing an escaping path: %v", err)
	}
}

func TestS3SignedMultipartUpload(t *testing.T) {
	d, target := liveS3(t, "")
	objectstore.SetMultipartThreshold(d, 5<<20)
	ctx := context.Background()
	st, err := d.Open(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	planner := st.(storage.UploadPlanner)
	data := make([]byte, 8<<20+17)
	rand.Read(data)
	plan, err := planner.PlanUpload(ctx, "mp/signed", int64(len(data)), nil, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Kind != storage.UploadS3Multipart || plan.PartCount != 2 || plan.Ref == nil {
		t.Fatalf("plan = %+v", plan)
	}
	chunks := [][]byte{data[:plan.PartSize], data[plan.PartSize:]}
	specs := []storage.PartSpec{
		{Number: 1, Size: int64(len(chunks[0])), Checksums: storage.Checksums{storage.CRC32C: crc32c(chunks[0])}},
		{Number: 2, Size: int64(len(chunks[1])), Checksums: storage.Checksums{storage.CRC32C: crc32c(chunks[1])}},
	}
	signed, err := planner.SignParts(ctx, *plan.Ref, specs, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	var done []storage.CompletedPart
	for i, r := range signed {
		resp := send(t, r, chunks[i])
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("part %d: %d %s", i+1, resp.StatusCode, body)
		}
		done = append(done, storage.CompletedPart{Number: i + 1, ETag: resp.Header.Get("ETag"), Checksums: specs[i].Checksums})
	}
	if _, err := planner.CompleteUpload(ctx, *plan.Ref, done, storage.Checksums{storage.CRC32C: crc32c(data[1:])}); err == nil {
		t.Error("a wrong whole-object checksum was accepted")
	}
	info, err := planner.CompleteUpload(ctx, *plan.Ref, done, storage.Checksums{storage.CRC32C: crc32c(data)})
	if err != nil {
		t.Fatalf("complete: %v", err)
	}
	if info.Size != int64(len(data)) || info.Checksums[storage.CRC32C] != crc32c(data) {
		t.Errorf("completed = %+v", info)
	}

	aborted, err := planner.PlanUpload(ctx, "mp/aborted", int64(len(data)), nil, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := planner.AbortUpload(ctx, *aborted.Ref); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Stat(ctx, "mp/aborted"); storage.Classify(err) != storage.ErrNotFound {
		t.Errorf("aborted upload left an object: %v", err)
	}
}

// Browsing the root of a prefixed store lists what is under the prefix, not the bucket's root.
func TestS3BrowseOfAPrefixedStoreRoot(t *testing.T) {
	d, target := liveS3(t, `,"prefix":"b"`)
	ctx := context.Background()
	st, err := d.Open(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"x", "d/y"} {
		w, err := st.NewWriter(ctx, k, storage.WriteOptions{Size: 1})
		if err != nil {
			t.Fatal(err)
		}
		w.Write([]byte("1"))
		if _, err := w.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	page, err := storage.Browse(ctx, st, "", storage.BrowseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	got := append([]string{}, page.Prefixes...)
	for _, o := range page.Objects {
		got = append(got, o.Path)
	}
	if slices.Sort(got); strings.Join(got, " ") != "d/ x" {
		t.Errorf("browse of the store root = %q, want d/ and x", got)
	}
}
