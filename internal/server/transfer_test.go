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

package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	iamrepo "github.com/apache/airavata/api/iam/repository"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	credmodel "github.com/apache/airavata/api/credentials/model"
	datasvc "github.com/apache/airavata/api/data/service"
	"github.com/apache/airavata/internal/app"
	"github.com/apache/airavata/internal/orchestration/workarea"
	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/memstore"
	"github.com/apache/airavata/internal/storage/sshfs"
	"github.com/apache/airavata/internal/storage/transfer"
)

// fakeHost stands in for SSH. It registers as the SCP driver, validates configs as SCP
// does, records what it was asked to open, and keeps content in memory, so the rules
// above it — who may move a product's bytes, and which products can be moved at all —
// are testable without a host to log into.
type fakeHost struct {
	mem    *memstore.Driver
	opened []sshfs.Config
	// err, when set, fails every open, standing for an unreachable host.
	err error
	// beforeWrite, when set, runs as a write starts, standing for a change made mid-transfer.
	beforeWrite func()
	// sizeOnly makes the host prove nothing but an object's size.
	sizeOnly bool
}

type hookedStore struct {
	storage.Store
	before func()
}

func (s hookedStore) NewWriter(ctx context.Context, p string, opts storage.WriteOptions) (storage.Writer, error) {
	s.before()
	return s.Store.NewWriter(ctx, p, opts)
}

func newFakeHost() *fakeHost { return &fakeHost{mem: memstore.NewHost()} }

func (f *fakeHost) Kind() storage.Kind                { return storage.KindSCP }
func (f *fakeHost) CredentialKinds() []credmodel.Kind { return nil }
func (f *fakeHost) PathRules() storage.PathRules      { return sshfs.SCP(nil).PathRules() }
func (f *fakeHost) URI(cfg storage.Config, p string) string {
	return sshfs.SCP(nil).URI(cfg, p)
}
func (f *fakeHost) ConfigSchema() json.RawMessage { return json.RawMessage(`{}`) }

func (f *fakeHost) ParseConfig(raw json.RawMessage) (storage.Config, error) {
	return sshfs.SCP(nil).ParseConfig(raw)
}

func (f *fakeHost) Open(ctx context.Context, t storage.Target) (storage.Store, error) {
	cfg := t.Config.(sshfs.Config)
	f.opened = append(f.opened, cfg)
	if f.err != nil {
		return nil, storage.Wrap(storage.ErrTransient, "open", "", f.err)
	}
	st, err := f.mem.Open(ctx, storage.Target{Config: memstore.Config{Bucket: "host"}})
	if err != nil {
		return nil, err
	}
	if f.sizeOnly {
		st = sizeOnlyStore{st}
	}
	if f.beforeWrite == nil {
		return st, nil
	}
	return hookedStore{Store: st, before: f.beforeWrite}, nil
}

// sizeOnlyStore reports no checksum for what it writes, and cannot hash.
type sizeOnlyStore struct{ storage.Store }

func (s sizeOnlyStore) NewWriter(ctx context.Context, p string, o storage.WriteOptions) (storage.Writer, error) {
	w, err := s.Store.NewWriter(ctx, p, o)
	return sizeOnlyWriter{w}, err
}

type sizeOnlyWriter struct{ storage.Writer }

func (w sizeOnlyWriter) Commit() (storage.ObjectInfo, error) {
	info, err := w.Writer.Commit()
	info.Checksums = nil
	return info, err
}

func (f *fakeHost) put(p, content string) { f.mem.Bucket("host").Put(p, []byte(content)) }

func (f *fakeHost) get(p string) string {
	b, _ := f.mem.Bucket("host").Get(p)
	return string(b)
}

func (f *fakeHost) has(p string) bool {
	_, ok := f.mem.Bucket("host").Get(p)
	return ok
}

// touched reports whether anything was opened at all.
func (f *fakeHost) touched() bool { return len(f.opened) > 0 }

// withFakeHost replaces the transfer service with one over a fake SCP host, and rebuilds
// the routes over it.
func (h *harness) withFakeHost(limits transfer.Limits) *fakeHost {
	h.t.Helper()
	return h.withFakeHostAndUploadCap(limits, 0)
}

// withFakeHostAndUploadCap is withFakeHost with an upload cap.
func (h *harness) withFakeHostAndUploadCap(limits transfer.Limits, maxUpload int64) *fakeHost {
	h.t.Helper()
	fake := newFakeHost()
	repos := app.NewRepositories(h.db)
	registry := storage.NewRegistry(fake)
	opener := datasvc.NewStorageOpener(registry, repos.DataStorages, h.svcs.CredentialAccess, workarea.NewSlurm(repos.SlurmClusterConfigs, registry))
	h.svcs.DataTransfer = datasvc.NewDataTransferService(
		h.db, repos.DataProducts, repos.DataStorages, repos.Shares, repos.GroupMembers,
		iamrepo.NewPrincipalLoader(h.db, h.svcs.Permissions), opener, transfer.NewEngine(limits), maxUpload)
	h.rebuild()
	return fake
}

func (h *harness) withFakeTransport() *fakeHost { return h.withFakeHost(transfer.Limits{}) }

// upload issues a raw-body PUT, which is the shape `curl --data-binary` sends.
func (h *harness) upload(productID, token, body string) *httptest.ResponseRecorder {
	h.t.Helper()
	req := httptest.NewRequest(http.MethodPut,
		"/api/v1/data-products/"+productID+"/content", bytes.NewReader([]byte(body)))
	req.Header.Set("Content-Type", "application/octet-stream")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.srv.ServeHTTP(rec, req)
	return rec
}

// download issues a GET for a product's content.
func (h *harness) download(productID, token string) *httptest.ResponseRecorder {
	h.t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/data-products/"+productID+"/content", nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.srv.ServeHTTP(rec, req)
	return rec
}

// shareProductWithUser grants one user access to a product, as its owner, and returns
// the share's id so a test can widen it.
func (h *harness) shareProductWithUser(productID, userID, permission, ownerToken string) string {
	h.t.Helper()
	out := h.mustDo(http.MethodPost, "/api/v1/data-products/"+productID+"/shares", ownerToken,
		map[string]any{"principalType": "USER", "principalId": userID, "permission": permission},
		http.StatusCreated)
	return out["resourceSharingId"].(string)
}

// widenShare raises an existing share to permission.
func (h *harness) widenShare(productID, shareID, permission, ownerToken string) {
	h.t.Helper()
	h.mustDo(http.MethodPut, "/api/v1/data-products/"+productID+"/shares/"+shareID, ownerToken,
		map[string]any{"permission": permission}, http.StatusOK)
}

// An upload the storage proved only by size records the size and no checksum.
func TestDataProductUploadProvenBySizeRecordsNoChecksum(t *testing.T) {
	h := newHarness(t)
	fake := h.withFakeTransport()
	fake.sizeOnly = true
	_, productID := h.seedProduct("reads", tokenAlice)
	rec := h.upload(productID, tokenAlice, "ACGT")
	if rec.Code != http.StatusOK {
		t.Fatalf("upload: status = %d\nbody: %s", rec.Code, rec.Body.String())
	}
	var uploaded map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &uploaded); err != nil {
		t.Fatal(err)
	}
	if uploaded["sizeBytes"] != float64(4) || uploaded["checksum"] != nil {
		t.Errorf("product after a size-only upload = %v, want its size and no checksum", uploaded)
	}
}

// Content goes out and comes back at the path the product names, and arriving moves
// the product to PROVISIONED — the dataset it was registered for is now where it says.
func TestDataProductContentRoundTrip(t *testing.T) {
	h := newHarness(t)
	fake := h.withFakeTransport()

	_, productID := h.seedProduct("reads", tokenAlice)

	out := h.mustDo(http.MethodGet, "/api/v1/data-products/"+productID, tokenAlice, nil, http.StatusOK)
	if out["provisionStatus"] != "REGISTERD" {
		t.Fatalf("new product status = %v, want REGISTERD", out["provisionStatus"])
	}

	rec := h.upload(productID, tokenAlice, "ACGT")
	if rec.Code != http.StatusOK {
		t.Fatalf("upload: status = %d, want 200\nbody: %s", rec.Code, rec.Body.String())
	}
	var uploaded map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &uploaded); err != nil {
		t.Fatalf("decode upload response: %v", err)
	}
	if uploaded["provisionStatus"] != "PROVISIONED" {
		t.Errorf("status after upload = %v, want PROVISIONED", uploaded["provisionStatus"])
	}

	// The bytes went to the path the product names, under the storage's host and
	// account rather than anything the caller supplied.
	if got := fake.get("/scratch/reads"); got != "ACGT" {
		t.Errorf("remote content = %q, want ACGT", got)
	}
	if len(fake.opened) == 0 || fake.opened[0].Host != "reads.example.edu" ||
		fake.opened[0].LoginUser != "runner" {
		t.Errorf("opened storage = %+v, want the storage's host and login user", fake.opened)
	}
	// Port 22 is supplied when the storage names none, since a transfer needs one.
	if fake.opened[0].Port != 22 {
		t.Errorf("port = %d, want 22", fake.opened[0].Port)
	}
	// What the upload proved is recorded on the product.
	if sum, _ := uploaded["checksum"].(string); uploaded["sizeBytes"] != float64(4) || !strings.HasPrefix(sum, "sha256:") {
		t.Errorf("product after upload = %v, want its size and sha256 recorded", uploaded)
	}

	rec = h.download(productID, tokenAlice)
	if rec.Code != http.StatusOK {
		t.Fatalf("download: status = %d, want 200\nbody: %s", rec.Code, rec.Body.String())
	}
	if got := rec.Body.String(); got != "ACGT" {
		t.Errorf("downloaded %q, want ACGT", got)
	}
	if got := rec.Header().Get("Content-Length"); got != "4" {
		t.Errorf("Content-Length = %q, want 4", got)
	}
	if got := rec.Header().Get("Content-Disposition"); got != `attachment; filename=reads` {
		t.Errorf("Content-Disposition = %q, want the remote basename", got)
	}
}

// A browser sends a multipart form rather than a raw body, and the content is taken
// from the part named "file".
func TestDataProductUploadAcceptsMultipart(t *testing.T) {
	h := newHarness(t)
	fake := h.withFakeTransport()

	_, productID := h.seedProduct("reads", tokenAlice)

	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	part, err := form.CreateFormFile("file", "reads.fasta")
	if err != nil {
		t.Fatalf("create form file: %v", err)
	}
	if _, err := part.Write([]byte("GATTACA")); err != nil {
		t.Fatalf("write form file: %v", err)
	}
	if err := form.Close(); err != nil {
		t.Fatalf("close form: %v", err)
	}

	req := httptest.NewRequest(http.MethodPut, "/api/v1/data-products/"+productID+"/content", &body)
	req.Header.Set("Content-Type", form.FormDataContentType())
	req.Header.Set("Authorization", "Bearer "+tokenAlice)
	rec := httptest.NewRecorder()
	h.srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("multipart upload: status = %d, want 200\nbody: %s", rec.Code, rec.Body.String())
	}
	// The remote name comes from the product, not from the part's filename: a product
	// names where its data lives, and an upload does not get to move it.
	if got := fake.get("/scratch/reads"); got != "GATTACA" {
		t.Errorf("remote content = %q, want GATTACA", got)
	}
}

// Reading a product's bytes takes READ and writing them takes WRITE, which is the same
// standing the record itself is read and edited under.
func TestDataProductContentRespectsShares(t *testing.T) {
	h := newHarness(t)
	fake := h.withFakeTransport()

	_, productID := h.seedProduct("reads", tokenAlice)
	fake.put("/scratch/reads", "ACGT")

	// A stranger reaches neither, and nothing is attempted against the host.
	if rec := h.download(productID, tokenBob); rec.Code != http.StatusForbidden {
		t.Errorf("stranger download: status = %d, want 403", rec.Code)
	}
	if rec := h.upload(productID, tokenBob, "nope"); rec.Code != http.StatusForbidden {
		t.Errorf("stranger upload: status = %d, want 403", rec.Code)
	}
	if fake.touched() {
		t.Errorf("a refused request still reached the host: %+v", fake)
	}

	// READ opens the download and leaves the upload shut.
	shareID := h.shareProductWithUser(productID, "bob", "READ", tokenAlice)
	if rec := h.download(productID, tokenBob); rec.Code != http.StatusOK {
		t.Errorf("READ download: status = %d, want 200", rec.Code)
	}
	if rec := h.upload(productID, tokenBob, "nope"); rec.Code != http.StatusForbidden {
		t.Errorf("READ upload: status = %d, want 403", rec.Code)
	}
	if got := fake.get("/scratch/reads"); got != "ACGT" {
		t.Errorf("a refused upload changed the remote file: %q", got)
	}

	// WRITE opens both, since WRITE implies READ.
	h.widenShare(productID, shareID, "WRITE", tokenAlice)
	if rec := h.upload(productID, tokenBob, "TTTT"); rec.Code != http.StatusOK {
		t.Errorf("WRITE upload: status = %d, want 200", rec.Code)
	}
	if got := fake.get("/scratch/reads"); got != "TTTT" {
		t.Errorf("remote content = %q, want TTTT", got)
	}
}

// A share on the product is enough on its own. The storage it lives on is never shared
// here, and it is the storage that holds the credential: requiring a share on that too
// would make sharing a product useless, and granting one would hand over every dataset
// on the host rather than the one meant.
func TestDataProductContentNeedsNoStorageShare(t *testing.T) {
	h := newHarness(t)
	fake := h.withFakeTransport()

	storageID, productID := h.seedProduct("reads", tokenAlice)
	fake.put("/scratch/reads", "ACGT")
	h.shareProductWithUser(productID, "bob", "READ", tokenAlice)

	// Bob cannot so much as read the storage record.
	h.mustDo(http.MethodGet, "/api/v1/scp-data-storages/"+storageID, tokenBob, nil, http.StatusForbidden)

	if rec := h.download(productID, tokenBob); rec.Code != http.StatusOK {
		t.Fatalf("download under a product share: status = %d, want 200\nbody: %s", rec.Code, rec.Body.String())
	}
}

// An anonymous caller reaches nothing: these routes carry data, and none of the data
// vertical is readable without a token.
func TestDataProductContentRefusesAnonymous(t *testing.T) {
	h := newHarness(t)
	fake := h.withFakeTransport()

	_, productID := h.seedProduct("reads", tokenAlice)

	if rec := h.download(productID, ""); rec.Code != http.StatusUnauthorized {
		t.Errorf("anonymous download: status = %d, want 401", rec.Code)
	}
	if rec := h.upload(productID, "", "nope"); rec.Code != http.StatusUnauthorized {
		t.Errorf("anonymous upload: status = %d, want 401", rec.Code)
	}
	if fake.touched() {
		t.Errorf("an anonymous request reached the host: %+v", fake)
	}
}

// A product that names no id at all is a 404, and the body of a write to one is never
// read: the caller is told before they are asked for bytes.
func TestDataProductContentUnknownProduct(t *testing.T) {
	h := newHarness(t)
	fake := h.withFakeTransport()

	if rec := h.download("no-such-product", tokenAlice); rec.Code != http.StatusNotFound {
		t.Errorf("download of a missing product: status = %d, want 404", rec.Code)
	}
	if rec := h.upload("no-such-product", tokenAlice, "body"); rec.Code != http.StatusNotFound {
		t.Errorf("upload to a missing product: status = %d, want 404", rec.Code)
	}
	if fake.touched() {
		t.Errorf("a request for a missing product reached the host: %+v", fake)
	}
}

// A directory product moves as a tree, which single-file SCP does not do. Refusing it
// beats transferring the one file a recursive copy would have started with.
func TestDataProductContentRefusesDirectoryProducts(t *testing.T) {
	h := newHarness(t)
	fake := h.withFakeTransport()

	_, storageID := h.seedStorage("outputs", tokenAlice)
	out := h.mustDo(http.MethodPost, "/api/v1/data-products", tokenAlice, map[string]any{
		"dataName": "outputs", "isFile": false, "path": "/scratch/outputs", "dataStorageId": storageID,
	}, http.StatusCreated)
	productID := out["dataId"].(string)

	if rec := h.download(productID, tokenAlice); rec.Code != http.StatusBadRequest {
		t.Errorf("download of a directory product: status = %d, want 400", rec.Code)
	}
	if rec := h.upload(productID, tokenAlice, "body"); rec.Code != http.StatusBadRequest {
		t.Errorf("upload to a directory product: status = %d, want 400", rec.Code)
	}
	if fake.touched() {
		t.Errorf("a directory product reached the host: %+v", fake)
	}
}

// A host that cannot be reached is the upstream's failure, not the request's, and the
// product's status is left where it was rather than recorded as provisioned.
func TestDataProductContentReportsUnreachableHost(t *testing.T) {
	h := newHarness(t)
	fake := h.withFakeTransport()
	fake.err = errors.New("connection refused")

	_, productID := h.seedProduct("reads", tokenAlice)

	if rec := h.download(productID, tokenAlice); rec.Code != http.StatusBadGateway {
		t.Errorf("download from an unreachable host: status = %d, want 502", rec.Code)
	}
	if rec := h.upload(productID, tokenAlice, "ACGT"); rec.Code != http.StatusBadGateway {
		t.Errorf("upload to an unreachable host: status = %d, want 502", rec.Code)
	}

	out := h.mustDo(http.MethodGet, "/api/v1/data-products/"+productID, tokenAlice, nil, http.StatusOK)
	if out["provisionStatus"] != "REGISTERD" {
		t.Errorf("status after a failed upload = %v, want REGISTERD", out["provisionStatus"])
	}
}

// An upload past the cap is reported as too large rather than as malformed, and
// nothing reaches the host: the body is refused while it is still being staged.
func TestDataProductUploadRefusesOversizedBody(t *testing.T) {
	h := newHarness(t)
	fake := h.withFakeHost(transfer.Limits{MaxBytes: 8})

	_, productID := h.seedProduct("reads", tokenAlice)

	if rec := h.upload(productID, tokenAlice, "ACGTACGTACGT"); rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized upload: status = %d, want 413\nbody: %s", rec.Code, rec.Body.String())
	}
	if fake.has("/scratch/reads") {
		t.Errorf("an oversized upload still wrote content: %q", fake.get("/scratch/reads"))
	}

	// A body inside the cap is unaffected.
	if rec := h.upload(productID, tokenAlice, "ACGT"); rec.Code != http.StatusOK {
		t.Errorf("upload within the cap: status = %d, want 200\nbody: %s", rec.Code, rec.Body.String())
	}
}

// The upload cap applies to uploads alone, whatever their shape, and leaves nothing on
// the host; staging is capped separately.
func TestDataProductUploadCapRefusesLargeBodies(t *testing.T) {
	h := newHarness(t)
	fake := h.withFakeHostAndUploadCap(transfer.Limits{}, 8)
	_, productID := h.seedProduct("reads", tokenAlice)

	if rec := h.upload(productID, tokenAlice, "ACGTACGTACGT"); rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("upload with a length past the cap: status = %d, want 413\n%s", rec.Code, rec.Body.String())
	}
	req := httptest.NewRequest(http.MethodPut, "/api/v1/data-products/"+productID+"/content",
		io.MultiReader(strings.NewReader("ACGTAC"), strings.NewReader("GTACGT")))
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Authorization", "Bearer "+tokenAlice)
	req.ContentLength = -1
	rec := httptest.NewRecorder()
	h.srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("upload of unknown length past the cap: status = %d, want 413\n%s", rec.Code, rec.Body.String())
	}
	if fake.has("/scratch/reads") {
		t.Errorf("an oversized upload wrote content: %q", fake.get("/scratch/reads"))
	}
	if rec := h.upload(productID, tokenAlice, "ACGTACGT"); rec.Code != http.StatusOK {
		t.Errorf("upload at the cap: status = %d, want 200\n%s", rec.Code, rec.Body.String())
	}
}

// A multipart body carrying no part named "file" has no content to write, and says so
// rather than writing an empty file over the dataset.
func TestDataProductUploadRejectsMultipartWithoutFilePart(t *testing.T) {
	h := newHarness(t)
	fake := h.withFakeTransport()

	_, productID := h.seedProduct("reads", tokenAlice)
	fake.put("/scratch/reads", "ACGT")

	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	if err := form.WriteField("notes", "wrong field name"); err != nil {
		t.Fatalf("write field: %v", err)
	}
	if err := form.Close(); err != nil {
		t.Fatalf("close form: %v", err)
	}

	req := httptest.NewRequest(http.MethodPut, "/api/v1/data-products/"+productID+"/content", &body)
	req.Header.Set("Content-Type", form.FormDataContentType())
	req.Header.Set("Authorization", "Bearer "+tokenAlice)
	rec := httptest.NewRecorder()
	h.srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("multipart without a file part: status = %d, want 400\nbody: %s", rec.Code, rec.Body.String())
	}
	if got := fake.get("/scratch/reads"); got != "ACGT" {
		t.Errorf("remote content = %q, want it untouched", got)
	}
}

// A product renamed or deleted while its content uploads keeps the change; the upload's record is refused.
func TestUploadDoesNotOverwriteAProductChangedMidTransfer(t *testing.T) {
	h := newHarness(t)
	fake := h.withFakeTransport()
	_, productID := h.seedProduct("reads", tokenAlice)

	fake.beforeWrite = func() {
		h.db.Exec(`UPDATE data_products SET path = '/scratch/renamed' WHERE data_id = ?`, productID)
	}
	if rec := h.upload(productID, tokenAlice, "ACGT"); rec.Code != http.StatusConflict {
		t.Fatalf("upload over a renamed product: status = %d, want 409\nbody: %s", rec.Code, rec.Body.String())
	}
	out := h.mustDo(http.MethodGet, "/api/v1/data-products/"+productID, tokenAlice, nil, http.StatusOK)
	if out["path"] != "/scratch/renamed" || out["sizeBytes"] != nil || out["provisionStatus"] != "REGISTERD" {
		t.Errorf("product after the refused upload = %v, want the rename kept and nothing recorded", out)
	}

	fake.beforeWrite = func() {
		h.db.Exec(`DELETE FROM data_products WHERE data_id = ?`, productID)
	}
	h.db.Exec(`UPDATE data_products SET path = '/scratch/reads' WHERE data_id = ?`, productID)
	if rec := h.upload(productID, tokenAlice, "ACGT"); rec.Code != http.StatusConflict {
		t.Fatalf("upload over a deleted product: status = %d, want 409\nbody: %s", rec.Code, rec.Body.String())
	}
	h.mustDo(http.MethodGet, "/api/v1/data-products/"+productID, tokenAlice, nil, http.StatusNotFound)
}

// Re-pointing a product forgets what was verified at its old location; renaming it does not.
func TestRepointingAProductClearsWhatWasVerified(t *testing.T) {
	h := newHarness(t)
	h.withFakeTransport()
	storageID, productID := h.seedProduct("reads", tokenAlice)
	if rec := h.upload(productID, tokenAlice, "ACGT"); rec.Code != http.StatusOK {
		t.Fatalf("upload: status = %d\nbody: %s", rec.Code, rec.Body.String())
	}
	update := map[string]any{"dataName": "renamed", "isFile": true, "path": "/scratch/reads", "dataStorageId": storageID}
	out := h.mustDo(http.MethodPut, "/api/v1/data-products/"+productID, tokenAlice, update, http.StatusOK)
	if out["sizeBytes"] != float64(4) || out["checksum"] == nil {
		t.Errorf("renamed product = %v, want what was verified kept", out)
	}
	update["path"] = "/scratch/other"
	out = h.mustDo(http.MethodPut, "/api/v1/data-products/"+productID, tokenAlice, update, http.StatusOK)
	for _, field := range []string{"sizeBytes", "checksum", "versionId", "verifiedAt"} {
		if out[field] != nil {
			t.Errorf("re-pointed product %s = %v, want it cleared", field, out[field])
		}
	}
}
