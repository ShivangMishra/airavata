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
	"context"
	"encoding/json"
	"errors"
	datamodel "github.com/apache/airavata/api/data/model"
	"github.com/apache/airavata/internal/app"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

func (h *harness) shareWithUser(resource, id, userID, permission, ownerToken string) {
	h.t.Helper()
	h.mustDo(http.MethodPost, "/api/v1/"+resource+"/"+id+"/shares", ownerToken,
		map[string]any{"principalType": "USER", "principalId": userID, "permission": permission}, http.StatusCreated)
}

func (h *harness) seedObjectProduct(storageID, path, token string) string {
	h.t.Helper()
	out := h.mustDo(http.MethodPost, "/api/v1/data-products", token, map[string]any{
		"dataName": path, "isFile": true, "path": path, "dataStorageId": storageID,
	}, http.StatusCreated)
	return out["dataId"].(string)
}

func TestStorageKindsDescribeEachSupportedKind(t *testing.T) {
	h := newHarness(t)
	h.withObjectStore()
	h.mustDo(http.MethodGet, "/api/v1/data-storages/kinds", "", nil, http.StatusUnauthorized)

	rec := h.do(http.MethodGet, "/api/v1/data-storages/kinds", tokenBob, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("kinds: status = %d\n%s", rec.Code, rec.Body.String())
	}
	var kinds []map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &kinds); err != nil {
		t.Fatal(err)
	}
	byKind := map[string]map[string]any{}
	for _, k := range kinds {
		byKind[k["kind"].(string)] = k
	}
	if s3 := byKind["S3"]; s3 == nil || s3["usesSshCredential"] != false || s3["configSchema"] == nil {
		t.Errorf("S3 kind = %v", s3)
	}
	if scp := byKind["SCP"]; scp == nil || scp["usesSshCredential"] != true {
		t.Errorf("SCP kind = %v", scp)
	}
}

func TestStorageVerifyNeedsWriteAndClassifiesFailures(t *testing.T) {
	h := newHarness(t)
	mem := h.withObjectStore()
	_, storageID := h.seedObjectStorage("bucket", tokenAlice)
	path := "/api/v1/data-storages/" + storageID + "/verify"

	h.mustDo(http.MethodPost, path, "", nil, http.StatusUnauthorized)
	h.mustDo(http.MethodPost, path, tokenBob, nil, http.StatusForbidden)
	h.shareWithUser("data-storages", storageID, "bob", "READ", tokenAlice)
	h.mustDo(http.MethodPost, path, tokenBob, nil, http.StatusForbidden)

	out := h.mustDo(http.MethodPost, path, tokenAlice, nil, http.StatusOK)
	if out["ok"] != true || out["signedReads"] != false || out["uploadPlans"] != false {
		t.Errorf("verify = %v", out)
	}
	_, writable := h.seedObjectStorage("writable", tokenAlice)
	h.shareWithUser("data-storages", writable, "bob", "WRITE", tokenAlice)
	h.mustDo(http.MethodPost, "/api/v1/data-storages/"+writable+"/verify", tokenBob, nil, http.StatusOK)

	mem.FailOpen = errors.New("unreachable")
	out = h.mustDo(http.MethodPost, path, tokenAlice, nil, http.StatusOK)
	if e, _ := out["error"].(map[string]any); out["ok"] != false || e["class"] != "TRANSIENT" {
		t.Errorf("verify of an unreachable storage = %v", out)
	}
}

func TestStorageBrowseListsOneLevelInPages(t *testing.T) {
	h := newHarness(t)
	mem := h.withObjectStore()
	_, storageID := h.seedObjectStorage("bucket", tokenAlice)
	for _, k := range []string{"a.txt", "dir/b.txt", "dir/sub/c.txt", "z.txt"} {
		mem.Bucket("bucket").Put(k, []byte(k))
	}
	path := "/api/v1/data-storages/" + storageID + "/objects"

	h.mustDo(http.MethodGet, path, "", nil, http.StatusUnauthorized)
	h.mustDo(http.MethodGet, path, tokenBob, nil, http.StatusForbidden)
	h.shareWithUser("data-storages", storageID, "bob", "READ", tokenAlice)

	out := h.mustDo(http.MethodGet, path, tokenBob, nil, http.StatusOK)
	if got := listed(out); got != "a.txt dir/ z.txt" {
		t.Errorf("root listing = %q", got)
	}
	out = h.mustDo(http.MethodGet, path+"?prefix=dir/", tokenBob, nil, http.StatusOK)
	if got := listed(out); got != "dir/b.txt dir/sub/" {
		t.Errorf("dir/ listing = %q", got)
	}

	var seen []string
	token := ""
	for range 5 {
		out = h.mustDo(http.MethodGet, path+"?pageSize=1&pageToken="+token, tokenBob, nil, http.StatusOK)
		seen = append(seen, listed(out))
		token, _ = out["nextPageToken"].(string)
		if token == "" {
			break
		}
	}
	if got := join(seen); got != "a.txt dir/ z.txt" {
		t.Errorf("paged listing = %q", got)
	}
	h.mustDo(http.MethodGet, path+"?pageSize=0", tokenBob, nil, http.StatusBadRequest)
}

func TestSignedURLsFallBackWhenTheStorageCannotSign(t *testing.T) {
	h := newHarness(t)
	h.withObjectStore()
	_, storageID := h.seedObjectStorage("bucket", tokenAlice)
	id := h.seedObjectProduct(storageID, "data/x.csv", tokenAlice)
	base := "/api/v1/data-products/" + id

	for _, route := range []string{"/download-url", "/upload-url", "/verify"} {
		h.mustDo(http.MethodPost, base+route, "", map[string]any{"size": 3}, http.StatusUnauthorized)
		h.mustDo(http.MethodPost, base+route, tokenBob, map[string]any{"size": 3}, http.StatusForbidden)
	}

	h.shareWithUser("data-products", id, "bob", "READ", tokenAlice)
	h.mustDo(http.MethodPost, base+"/download-url", tokenBob, nil, http.StatusConflict)
	h.mustDo(http.MethodPost, base+"/upload-url", tokenBob, map[string]any{"size": 3}, http.StatusForbidden)
	h.mustDo(http.MethodPost, base+"/verify", tokenBob, nil, http.StatusForbidden)

	if rec := h.do(http.MethodPost, base+"/upload-url", tokenAlice, map[string]any{"size": 3}); rec.Header().Get("Cache-Control") != "no-store" {
		t.Errorf("upload-url Cache-Control = %q", rec.Header().Get("Cache-Control"))
	}
	h.mustDo(http.MethodPost, base+"/upload-url", tokenAlice, map[string]any{}, http.StatusBadRequest)
	plan := h.mustDo(http.MethodPost, base+"/upload-url", tokenAlice, map[string]any{"size": 3}, http.StatusOK)
	if plan["kind"] != "RELAY" || plan["contentUrl"] != base+"/content" {
		t.Errorf("plan = %v", plan)
	}
	parts := map[string]any{"parts": []map[string]any{{"number": 1, "size": 3, "crc32c": "AAAAAA=="}}}
	h.mustDo(http.MethodPost, base+"/upload-url/u1/parts", tokenAlice, parts, http.StatusConflict)
	h.mustDo(http.MethodDelete, base+"/upload-url/u1", tokenAlice, nil, http.StatusConflict)
}

func TestProductVerifyRecordsWhatTheStorageHolds(t *testing.T) {
	h := newHarness(t)
	mem := h.withObjectStore()
	_, storageID := h.seedObjectStorage("bucket", tokenAlice)
	id := h.seedObjectProduct(storageID, "data/x.csv", tokenAlice)
	path := "/api/v1/data-products/" + id + "/verify"

	h.mustDo(http.MethodPost, path, tokenAlice, nil, http.StatusNotFound)
	mem.Bucket("bucket").Put("data/x.csv", []byte("hello"))
	h.shareWithUser("data-products", id, "bob", "WRITE", tokenAlice)
	out := h.mustDo(http.MethodPost, path, tokenBob, nil, http.StatusOK)
	if out["sizeBytes"] != float64(5) || out["provisionStatus"] != "PROVISIONED" || out["verifiedAt"] == nil {
		t.Errorf("verified product = %v", out)
	}
}

func listed(page map[string]any) string {
	var out []string
	objs, _ := page["objects"].([]any)
	prefixes, _ := page["prefixes"].([]any)
	for _, o := range objs {
		out = append(out, o.(map[string]any)["path"].(string))
	}
	for _, p := range prefixes {
		out = append(out, p.(string))
	}
	slices.Sort(out)
	return strings.Join(out, " ")
}

func join(parts []string) string {
	var out []string
	for _, p := range parts {
		if p != "" {
			out = append(out, p)
		}
	}
	return strings.Join(out, " ")
}

// READ on a storage never becomes a write: a grantee may still register a product on it
// to read a file, but writing its bytes needs WRITE on the storage for the caller or the
// product's owner.
func TestReadOnAStorageDoesNotLetAProductWriteToIt(t *testing.T) {
	h := newHarness(t)
	mem := h.withObjectStore()
	_, storageID := h.seedObjectStorage("bucket", tokenAlice)
	mem.Bucket("bucket").Put("shared/in.csv", []byte("a,b"))
	share := h.shareStorageWithUser(storageID, "bob", "READ", tokenAlice)

	bobs := h.seedObjectProduct(storageID, "shared/in.csv", tokenBob)
	if rec := h.download(bobs, tokenBob); rec.Code != http.StatusOK || rec.Body.String() != "a,b" {
		t.Errorf("READ grantee downloading their product: %d %q", rec.Code, rec.Body.String())
	}
	if rec := h.upload(bobs, tokenBob, "overwritten"); rec.Code != http.StatusForbidden {
		t.Errorf("READ grantee uploading through their product: %d, want 403", rec.Code)
	}
	h.mustDo(http.MethodPost, "/api/v1/data-products/"+bobs+"/upload-url", tokenBob, map[string]any{"size": 3}, http.StatusForbidden)
	if got, _ := mem.Bucket("bucket").Get("shared/in.csv"); string(got) != "a,b" {
		t.Errorf("object after refused writes = %q", got)
	}

	// The storage's owner may write it, so the product shared on to them is writable.
	h.shareWithUser("data-products", bobs, "alice", "WRITE", tokenBob)
	if rec := h.upload(bobs, tokenAlice, "x,y"); rec.Code >= 300 {
		t.Errorf("storage owner uploading through a WRITE-shared product: %d %s", rec.Code, rec.Body.String())
	}

	// With WRITE on the storage, the grantee's own product is writable.
	h.mustDo(http.MethodPut, "/api/v1/data-storages/"+storageID+"/shares/"+share, tokenAlice,
		map[string]any{"permission": "WRITE"}, http.StatusOK)
	if rec := h.upload(bobs, tokenBob, "p,q"); rec.Code >= 300 {
		t.Errorf("WRITE grantee uploading through their product: %d %s", rec.Code, rec.Body.String())
	}

	// A product its storage's owner shares for WRITE is writable without any storage share.
	_, other := h.seedObjectStorage("private", tokenAlice)
	alices := h.seedObjectProduct(other, "out.csv", tokenAlice)
	h.shareWithUser("data-products", alices, "bob", "WRITE", tokenAlice)
	if rec := h.upload(alices, tokenBob, "1,2"); rec.Code >= 300 {
		t.Errorf("product WRITE grantee uploading to the owner's storage: %d %s", rec.Code, rec.Body.String())
	}
}

// The caller's own products say WRITE, as GET /data-products/{id} does.
func TestOwnProductsListTheirPermission(t *testing.T) {
	h := newHarness(t)
	_, id := h.seedProduct("mine", tokenAlice)
	var own map[string]any
	for _, p := range h.list("/api/v1/data-products/me", tokenAlice) {
		if p["dataId"] == id {
			own = p
		}
	}
	if own == nil || own["permission"] != "WRITE" {
		t.Errorf("own product in /me = %v, want it listed with permission WRITE", own)
	}
}

// A verification is recorded only while the product still names the storage kind it was
// read with: an in-place product whose config id equals a storage id is not confused with it.
func TestRecordVerifiedChecksTheStorageKind(t *testing.T) {
	h := newHarness(t)
	path, id := "/work/out.csv", "shared-id"
	product := &datamodel.DataProduct{ID: "p-hpc", IsFile: true, Path: &path, DataStorageID: &id,
		DataStorageType: datamodel.DataStorageTypeHPC, CreatedAt: 1}
	if err := h.db.Create(product).Error; err != nil {
		t.Fatalf("seed: %v", err)
	}
	size := int64(3)
	stale := *product
	stale.DataStorageType, stale.SizeBytes = datamodel.DataStorageTypeSCP, &size
	if ok, err := app.NewRepositories(h.db).DataProducts.RecordVerified(context.Background(), &stale); err != nil || ok {
		t.Errorf("RecordVerified under another storage kind = %v, %v; want nothing recorded", ok, err)
	}
	product.SizeBytes = &size
	if ok, err := app.NewRepositories(h.db).DataProducts.RecordVerified(context.Background(), product); err != nil || !ok {
		t.Errorf("RecordVerified under the product's own kind = %v, %v; want it recorded", ok, err)
	}
}

// A product's path is checked against its storage when it is registered or moved, with
// the reason in the 400; a path an earlier release stored stays editable.
func TestProductPathIsCheckedAgainstItsStorage(t *testing.T) {
	h := newHarness(t)
	h.withObjectStore()
	key := h.seedSSHCredential("paths", tokenAlice)
	storage := func(config map[string]any) string {
		return h.mustDo(http.MethodPost, "/api/v1/data-storages", tokenAlice, map[string]any{
			"dataName": "ssh", "kind": "SCP", "sshCredentialId": key, "config": config,
		}, http.StatusCreated)["dataId"].(string)
	}
	plain := storage(map[string]any{"host": "h.example.edu", "loginUser": "u"})
	rooted := storage(map[string]any{"host": "h.example.edu", "loginUser": "u", "rootPath": "lab"})
	_, bucket := h.seedObjectStorage("paths", tokenAlice)
	register := func(storageID, path string, isFile bool) *httptest.ResponseRecorder {
		return h.do(http.MethodPost, "/api/v1/data-products", tokenAlice, map[string]any{
			"dataName": "p", "isFile": isFile, "path": path, "dataStorageId": storageID})
	}
	for _, c := range []struct {
		storage, path string
		isFile        bool
		want          int
		reason        string
	}{
		{plain, "/data/../shared/x.csv", true, http.StatusCreated, ""},
		{rooted, "runs/x.csv", true, http.StatusCreated, ""},
		{rooted, "/abs/x.csv", true, http.StatusBadRequest, "absolute path on a storage with a root path"},
		{rooted, "../x.csv", true, http.StatusBadRequest, "relative path segment"},
		{bucket, "/abs/x.csv", true, http.StatusBadRequest, "absolute path"},
		{bucket, "runs/", true, http.StatusBadRequest, "cannot end in /"},
		{bucket, "runs/", false, http.StatusCreated, ""},
	} {
		rec := register(c.storage, c.path, c.isFile)
		if rec.Code != c.want || !strings.Contains(rec.Body.String(), c.reason) {
			t.Errorf("register %q: %d %s; want %d naming %q", c.path, rec.Code, rec.Body.String(), c.want, c.reason)
		}
	}

	legacy := h.mustDo(http.MethodPost, "/api/v1/data-products", tokenAlice, map[string]any{
		"dataName": "old", "isFile": true, "path": "runs/ok.csv", "dataStorageId": rooted}, http.StatusCreated)["dataId"].(string)
	if err := h.db.Exec(`UPDATE data_products SET path = ? WHERE data_id = ?`, "/abs/old.csv", legacy).Error; err != nil {
		t.Fatal(err)
	}
	h.mustDo(http.MethodPut, "/api/v1/data-products/"+legacy, tokenAlice, map[string]any{
		"dataName": "renamed", "isFile": true, "path": "/abs/old.csv", "dataStorageId": rooted}, http.StatusOK)
}
