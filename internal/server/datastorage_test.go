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
	"fmt"
	iamrepo "github.com/apache/airavata/api/iam/repository"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/apache/airavata/internal/app"
	"github.com/apache/airavata/internal/orchestration/workarea"
	"github.com/apache/airavata/internal/ssh"
	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/memstore"
	"github.com/apache/airavata/internal/storage/sshfs"
	"github.com/apache/airavata/internal/storage/transfer"

	credmodel "github.com/apache/airavata/api/credentials/model"
	credentialssvc "github.com/apache/airavata/api/credentials/service"
	datamodel "github.com/apache/airavata/api/data/model"
	datasvc "github.com/apache/airavata/api/data/service"
)

// withObjectStore registers a memstore driver as kind S3 (taking AWS keys) beside SCP,
// and rebuilds the storage and transfer services over it.
func (h *harness) withObjectStore() *memstore.Driver {
	h.t.Helper()
	mem := memstore.NewKind(storage.KindS3)
	mem.Credentials = []credmodel.Kind{credmodel.KindAWSAccessKey}
	repos := app.NewRepositories(h.db)
	registry := storage.NewRegistry(sshfs.SCP(ssh.NewGlobalSSHContext()), mem)
	opener := datasvc.NewStorageOpener(registry, repos.DataStorages, h.svcs.CredentialAccess, workarea.NewSlurm(repos.SlurmClusterConfigs, registry))
	h.svcs.DataStorage = datasvc.NewDataStorageService(h.db, repos.DataStorages, repos.Shares, registry,
		credentialssvc.NewKeyAccess(repos.SSHCredentials), h.svcs.CredentialAccess, opener, repos.DataProducts, repos.Users, repos.GroupMembers)
	h.svcs.DataTransfer = datasvc.NewDataTransferService(h.db, repos.DataProducts, repos.DataStorages, repos.Shares, repos.GroupMembers, iamrepo.NewPrincipalLoader(h.db, h.svcs.Permissions), opener, transfer.NewEngine(transfer.Limits{}), 0)
	h.rebuild()
	return mem
}

func s3StorageBody(name, bucket, credentialID string) map[string]any {
	return map[string]any{"dataName": name, "kind": "S3", "config": map[string]any{"bucket": bucket}, "credentialId": credentialID}
}

func (h *harness) seedObjectStorage(name, token string) (credentialID, storageID string) {
	h.t.Helper()
	credentialID = h.seedCredential(name, token)
	out := h.mustDo(http.MethodPost, "/api/v1/data-storages", token, s3StorageBody(name, name, credentialID), http.StatusCreated)
	return credentialID, out["dataId"].(string)
}

func TestDataStorageCreateValidatesKindConfigAndCredential(t *testing.T) {
	h := newHarness(t)
	h.withObjectStore()
	cred := h.seedCredential("aws", tokenAlice)
	key := h.seedSSHCredential("key", tokenAlice)

	out := h.mustDo(http.MethodPost, "/api/v1/data-storages", tokenAlice, s3StorageBody("bucket", "b1", cred), http.StatusCreated)
	if out["kind"] != "S3" || out["credentialId"] != cred || out["permission"] != "WRITE" {
		t.Errorf("create = %v", out)
	}
	if c, _ := out["credential"].(map[string]any); c["kind"] != "AWS_ACCESS_KEY" {
		t.Errorf("credential summary = %v", out["credential"])
	}
	h.mustDo(http.MethodPost, "/api/v1/data-storages", tokenAlice,
		map[string]any{"dataName": "public", "kind": "S3", "config": map[string]any{"bucket": "open"}, "anonymous": true}, http.StatusCreated)

	bad := []struct {
		name string
		body map[string]any
		want int
	}{
		{"unknown kind", map[string]any{"dataName": "x", "kind": "GCS", "config": map[string]any{"bucket": "b"}, "anonymous": true}, http.StatusBadRequest},
		{"bad config", map[string]any{"dataName": "x", "kind": "S3", "config": map[string]any{"bucket": "b", "secretKey": "nope"}, "credentialId": cred}, http.StatusBadRequest},
		{"no credential", map[string]any{"dataName": "x", "kind": "S3", "config": map[string]any{"bucket": "b"}}, http.StatusBadRequest},
		{"two credentials", map[string]any{"dataName": "x", "kind": "S3", "config": map[string]any{"bucket": "b"}, "credentialId": cred, "anonymous": true}, http.StatusBadRequest},
		{"ssh key on S3", map[string]any{"dataName": "x", "kind": "S3", "config": map[string]any{"bucket": "b"}, "sshCredentialId": key}, http.StatusBadRequest},
		{"anonymous SCP", map[string]any{"dataName": "x", "kind": "SCP", "config": map[string]any{"host": "h", "loginUser": "u"}, "anonymous": true}, http.StatusBadRequest},
		{"someone else's credential", s3StorageBody("x", "b", h.seedCredential("bobs", tokenBob)), http.StatusForbidden},
	}
	for _, tc := range bad {
		if rec := h.do(http.MethodPost, "/api/v1/data-storages", tokenAlice, tc.body); rec.Code != tc.want {
			t.Errorf("%s: status = %d, want %d\n%s", tc.name, rec.Code, tc.want, rec.Body.String())
		}
	}

	// A credential of a kind the driver does not take is refused.
	sas := h.mustDo(http.MethodPost, "/api/v1/credentials", tokenAlice, map[string]any{
		"credentialName": "sas", "kind": "AZURE_STORAGE_SHARED_KEY",
		"secret": map[string]any{"accountName": "acct", "accountKey": "a2V5"},
	}, http.StatusCreated)["credentialId"].(string)
	if rec := h.do(http.MethodPost, "/api/v1/data-storages", tokenAlice, s3StorageBody("x", "b", sas)); rec.Code != http.StatusBadRequest {
		t.Errorf("wrong credential kind: status = %d\n%s", rec.Code, rec.Body.String())
	}
}

func TestDataStorageRecordsWhenItWasCreatedAndUpdated(t *testing.T) {
	h := newHarness(t)
	h.withObjectStore()
	cred := h.seedCredential("aws", tokenAlice)
	created := h.mustDo(http.MethodPost, "/api/v1/data-storages", tokenAlice, s3StorageBody("bucket", "b1", cred), http.StatusCreated)
	id := created["dataId"].(string)
	got := h.mustDo(http.MethodGet, "/api/v1/data-storages/"+id, tokenAlice, nil, http.StatusOK)
	if got["createdAt"].(float64) <= 0 || got["updatedAt"].(float64) <= 0 || created["createdAt"] != got["createdAt"] {
		t.Fatalf("create answered %v/%v, stored %v/%v; want both timestamps set", created["createdAt"], created["updatedAt"], got["createdAt"], got["updatedAt"])
	}
	updated := h.mustDo(http.MethodPut, "/api/v1/data-storages/"+id, tokenAlice, s3StorageBody("renamed", "b1", cred), http.StatusOK)
	if updated["createdAt"] != got["createdAt"] || updated["updatedAt"].(float64) < got["updatedAt"].(float64) {
		t.Errorf("update moved createdAt or updatedAt backwards: %v/%v then %v/%v", got["createdAt"], got["updatedAt"], updated["createdAt"], updated["updatedAt"])
	}
}

// An SCP storage made through /data-storages is the same record the façade serves, with
// its legacy columns written; an object store carries sentinels there.
func TestDataStorageDualWritesLegacyColumns(t *testing.T) {
	h := newHarness(t)
	h.withObjectStore()
	key := h.seedSSHCredential("key", tokenAlice)
	scp := h.mustDo(http.MethodPost, "/api/v1/data-storages", tokenAlice, map[string]any{
		"dataName": "hpc", "kind": "SCP", "config": map[string]any{"host": "login.example.edu", "loginUser": "runner"}, "sshCredentialId": key,
	}, http.StatusCreated)
	if cfg, _ := scp["config"].(map[string]any); cfg["port"] != float64(22) {
		t.Errorf("config = %v, want the port defaulted", scp["config"])
	}
	legacy := h.mustDo(http.MethodGet, "/api/v1/scp-data-storages/"+scp["dataId"].(string), tokenAlice, nil, http.StatusOK)
	if legacy["hostName"] != "login.example.edu" || legacy["loginUser"] != "runner" || legacy["port"] != float64(22) {
		t.Errorf("façade view = %v", legacy)
	}

	_, s3 := h.seedObjectStorage("bucket", tokenAlice)
	var row datamodel.DataStorage
	if err := h.db.First(&row, "data_id = ?", s3).Error; err != nil {
		t.Fatal(err)
	}
	if row.HostName == nil || *row.HostName != "s3.invalid" || row.Port == nil || *row.Port != 22 || row.LoginUser == nil || *row.LoginUser != datamodel.SentinelLoginUser {
		t.Errorf("legacy columns = %v %v %v, want sentinels", row.HostName, row.Port, row.LoginUser)
	}
}

// A row the previous release wrote has no kind-specific config; it is read from the SSH columns.
func TestDataStorageReadsRowsWithoutConfig(t *testing.T) {
	h := newHarness(t)
	_, id := h.seedStorage("old", tokenAlice)
	if err := h.db.Exec(`UPDATE scp_data_storages SET config = NULL WHERE data_id = ?`, id).Error; err != nil {
		t.Fatal(err)
	}
	out := h.mustDo(http.MethodGet, "/api/v1/data-storages/"+id, tokenAlice, nil, http.StatusOK)
	if cfg, _ := out["config"].(map[string]any); out["kind"] != "SCP" || cfg["host"] != "old.example.edu" || cfg["loginUser"] != "runner" {
		t.Errorf("get = %v", out)
	}
}

// A WRITE grantee may rename an object store but not repoint it.
func TestDataStorageConnectionIdentityIsOwnerControlled(t *testing.T) {
	h := newHarness(t)
	h.withObjectStore()
	cred, id := h.seedObjectStorage("bucket", tokenAlice)
	h.shareStorageWithUser(id, "bob", "WRITE", tokenAlice)
	path := "/api/v1/data-storages/" + id

	h.mustDo(http.MethodPut, path, tokenBob, s3StorageBody("renamed", "bucket", cred), http.StatusOK)
	denied := map[string]map[string]any{
		"bucket":     s3StorageBody("renamed", "elsewhere", cred),
		"credential": {"dataName": "renamed", "kind": "S3", "config": map[string]any{"bucket": "bucket"}, "anonymous": true},
	}
	for name, body := range denied {
		if rec := h.do(http.MethodPut, path, tokenBob, body); rec.Code != http.StatusForbidden {
			t.Errorf("grantee changing %s: status = %d\n%s", name, rec.Code, rec.Body.String())
		}
	}
	if rec := h.do(http.MethodPut, path, tokenAdmin, s3StorageBody("renamed", "attacker", cred)); rec.Code != http.StatusForbidden {
		t.Errorf("admin repointing: status = %d\n%s", rec.Code, rec.Body.String())
	}
	h.mustDo(http.MethodPut, path, tokenAdmin, s3StorageBody("admin-renamed", "bucket", cred), http.StatusOK)
	h.mustDo(http.MethodPut, path, tokenAlice, s3StorageBody("renamed", "elsewhere", cred), http.StatusOK)
	if rec := h.do(http.MethodPut, path, tokenAlice, map[string]any{
		"dataName": "x", "kind": "SCP", "config": map[string]any{"host": "h", "loginUser": "u"}, "sshCredentialId": h.seedSSHCredential("k", tokenAlice),
	}); rec.Code != http.StatusBadRequest {
		t.Errorf("kind change: status = %d", rec.Code)
	}
	// SCP storages keep today's rule: WRITE may change the host.
	_, scp := h.seedStorage("hpc", tokenAlice)
	h.shareStorageWithUser(scp, "bob", "WRITE", tokenAlice)
	bobKey := h.seedSSHCredential("bobkey", tokenBob)
	h.mustDo(http.MethodPut, "/api/v1/scp-data-storages/"+scp, tokenBob, map[string]any{
		"dataName": "hpc", "hostName": "other.example.edu", "loginUser": "runner", "sshCredentialId": bobKey,
	}, http.StatusOK)
}

func TestSCPFacadeHidesOtherKindsAndIsDeprecated(t *testing.T) {
	h := newHarness(t)
	h.withObjectStore()
	_, s3 := h.seedObjectStorage("bucket", tokenAlice)
	_, scp := h.seedStorage("hpc", tokenAlice)

	if rec := h.do(http.MethodGet, "/api/v1/scp-data-storages/"+s3, tokenAlice, nil); rec.Code != http.StatusNotFound {
		t.Errorf("façade get of an S3 storage: status = %d", rec.Code)
	}
	if rec := h.do(http.MethodDelete, "/api/v1/scp-data-storages/"+s3, tokenAlice, nil); rec.Code != http.StatusNotFound {
		t.Errorf("façade delete of an S3 storage: status = %d", rec.Code)
	}
	if mine := h.list("/api/v1/scp-data-storages/me", tokenAlice); len(mine) != 1 || mine[0]["dataId"] != scp {
		t.Errorf("façade /me = %v, want only the SCP storage", mine)
	}
	if mine := h.list("/api/v1/data-storages/me", tokenAlice); len(mine) != 2 {
		t.Errorf("/data-storages/me = %v, want both", mine)
	}
	rec := h.do(http.MethodGet, "/api/v1/scp-data-storages/me", tokenAlice, nil)
	if rec.Header().Get("Deprecation") == "" || !strings.Contains(rec.Header().Get("Link"), "/api/v1/data-storages") {
		t.Errorf("façade headers = %v", rec.Header())
	}
	if rec := h.do(http.MethodGet, "/api/v1/data-storages/me", tokenAlice, nil); rec.Header().Get("Deprecation") != "" {
		t.Error("the new route must not be marked deprecated")
	}
	if rec := h.do(http.MethodGet, "/api/v1/scp-data-storages/"+scp+"/shares", tokenAlice, nil); rec.Code != http.StatusOK ||
		rec.Header().Get("Deprecation") == "" || !strings.Contains(rec.Header().Get("Link"), "/api/v1/data-storages") {
		t.Errorf("façade share route: %d, headers %v; want it marked deprecated", rec.Code, rec.Header())
	}
	if rec := h.do(http.MethodGet, "/api/v1/data-storages/"+scp+"/shares", tokenAlice, nil); rec.Header().Get("Deprecation") != "" {
		t.Error("the new share route must not be marked deprecated")
	}

	// Shares are one resource type: a share made through either route family shows on both.
	h.mustDo(http.MethodPost, "/api/v1/data-storages/"+scp+"/shares", tokenAlice,
		map[string]any{"principalType": "USER", "principalId": "bob", "permission": "READ"}, http.StatusCreated)
	if shared := h.list("/api/v1/scp-data-storages/shared-with-me", tokenBob); len(shared) != 1 {
		t.Errorf("façade shared-with-me = %v", shared)
	}
}

func TestDataStorageRoutesNeedAToken(t *testing.T) {
	h := newHarness(t)
	_, id := h.seedStorage("hpc", tokenAlice)
	for _, r := range []struct{ method, path string }{
		{http.MethodGet, "/api/v1/data-storages"}, {http.MethodGet, "/api/v1/data-storages/me"},
		{http.MethodGet, "/api/v1/data-storages/shared-with-me"}, {http.MethodPost, "/api/v1/data-storages"},
		{http.MethodGet, "/api/v1/data-storages/" + id}, {http.MethodPut, "/api/v1/data-storages/" + id},
		{http.MethodDelete, "/api/v1/data-storages/" + id},
	} {
		body := map[string]any{"dataName": "x", "kind": "S3", "config": map[string]any{"bucket": "b"}, "anonymous": true}
		if rec := h.do(r.method, r.path, "", body); rec.Code != http.StatusUnauthorized {
			t.Errorf("%s %s anonymously: status = %d", r.method, r.path, rec.Code)
		}
	}
}

// Deleting an object store removes its shares; its credential is then free to delete.
func TestDataStorageDeleteReleasesCredentialAndShares(t *testing.T) {
	h := newHarness(t)
	h.withObjectStore()
	cred, id := h.seedObjectStorage("bucket", tokenAlice)
	h.shareStorageWithUser(id, "bob", "READ", tokenAlice)

	if rec := h.do(http.MethodDelete, "/api/v1/credentials/"+cred, tokenAlice, nil); rec.Code != http.StatusConflict {
		t.Errorf("deleting a presented credential: status = %d", rec.Code)
	}
	if rec := h.do(http.MethodDelete, "/api/v1/data-storages/"+id, tokenBob, nil); rec.Code != http.StatusForbidden {
		t.Errorf("grantee delete: status = %d", rec.Code)
	}
	h.mustDo(http.MethodDelete, "/api/v1/data-storages/"+id, tokenAlice, nil, http.StatusNoContent)
	var n int64
	h.db.Table("resource_sharings").Where("resource_id = ?", id).Count(&n)
	if n != 0 {
		t.Errorf("%d share rows left behind", n)
	}
	h.mustDo(http.MethodDelete, "/api/v1/credentials/"+cred, tokenAlice, nil, http.StatusNoContent)
}

// A product on an object store takes the storage's kind and its content moves through the driver.
func TestProductOnObjectStoreRoundTrips(t *testing.T) {
	h := newHarness(t)
	mem := h.withObjectStore()
	_, storageID := h.seedObjectStorage("bucket", tokenAlice)

	if rec := h.do(http.MethodPost, "/api/v1/data-products", tokenAlice, map[string]any{
		"dataName": "x", "isFile": true, "path": "data/x.csv", "dataStorageId": storageID, "dataStorageType": "SCP",
	}); rec.Code != http.StatusBadRequest {
		t.Errorf("mismatched storage type: status = %d", rec.Code)
	}
	out := h.mustDo(http.MethodPost, "/api/v1/data-products", tokenAlice, map[string]any{
		"dataName": "x", "isFile": true, "path": "data/x.csv", "dataStorageId": storageID,
	}, http.StatusCreated)
	if out["dataStorageType"] != "S3" {
		t.Errorf("dataStorageType = %v, want S3", out["dataStorageType"])
	}
	id := out["dataId"].(string)
	if rec := h.upload(id, tokenAlice, "a,b\n1,2\n"); rec.Code != http.StatusOK && rec.Code != http.StatusNoContent {
		t.Fatalf("upload: status = %d\n%s", rec.Code, rec.Body.String())
	}
	if got, ok := mem.Bucket("bucket").Get("data/x.csv"); !ok || string(got) != "a,b\n1,2\n" {
		t.Errorf("object = %q (%v)", got, ok)
	}
	rec := h.download(id, tokenAlice)
	if body, _ := io.ReadAll(rec.Body); rec.Code != http.StatusOK || string(body) != "a,b\n1,2\n" {
		t.Errorf("download: status = %d body = %q", rec.Code, body)
	}
}

// The SCP façade's body has no rootPath, so an update through it keeps the stored one
// rather than lifting the confinement.
func TestSCPFacadeUpdateKeepsRootPath(t *testing.T) {
	h := newHarness(t)
	key, id := h.seedStorage("lab", tokenAlice)
	h.mustDo(http.MethodPut, "/api/v1/data-storages/"+id, tokenAlice, map[string]any{
		"dataName": "lab", "kind": "SCP", "sshCredentialId": key,
		"config": map[string]any{"host": "lab.example.edu", "loginUser": "runner", "rootPath": "/data/shared"},
	}, http.StatusOK)
	h.shareStorageWithUser(id, "bob", "WRITE", tokenAlice)

	for _, token := range []string{tokenBob, tokenAlice} {
		h.mustDo(http.MethodPut, "/api/v1/scp-data-storages/"+id, token, map[string]any{
			"dataName": "renamed", "hostName": "lab.example.edu", "loginUser": "runner", "sshCredentialId": key,
		}, http.StatusOK)
		out := h.mustDo(http.MethodGet, "/api/v1/data-storages/"+id, tokenAlice, nil, http.StatusOK)
		if cfg, _ := out["config"].(map[string]any); cfg["rootPath"] != "/data/shared" || out["dataName"] != "renamed" {
			t.Errorf("after a façade update: %v; want rootPath kept", out)
		}
	}
}

// The SCP façade's share routes reach only SCP storages, as its other routes do.
func TestSCPFacadeSharesOnlySCPStorages(t *testing.T) {
	h := newHarness(t)
	out := h.mustDo(http.MethodPost, "/api/v1/data-storages", tokenAlice,
		map[string]any{"dataName": "public", "kind": "S3", "config": map[string]any{"bucket": "open", "region": "us-east-1"}, "anonymous": true}, http.StatusCreated)
	s3ID := out["dataId"].(string)
	grant := map[string]any{"principalType": "USER", "principalId": "bob", "permission": "READ"}

	h.mustDo(http.MethodGet, "/api/v1/scp-data-storages/"+s3ID+"/shares", tokenAlice, nil, http.StatusNotFound)
	h.mustDo(http.MethodPost, "/api/v1/scp-data-storages/"+s3ID+"/shares", tokenAlice, grant, http.StatusNotFound)
	h.mustDo(http.MethodPost, "/api/v1/data-storages/"+s3ID+"/shares", tokenAlice, grant, http.StatusCreated)

	_, scpID := h.seedStorage("lab", tokenAlice)
	h.mustDo(http.MethodPost, "/api/v1/scp-data-storages/"+scpID+"/shares", tokenAlice, grant, http.StatusCreated)
}

// Pointing a storage somewhere else forgets what transfers verified on its products: the
// bytes recorded were at the old location. Renaming it changes nothing.
func TestRepointingAStorageForgetsItsProductsVerification(t *testing.T) {
	h := newHarness(t)
	h.withObjectStore()
	cred, storageID := h.seedObjectStorage("bucket", tokenAlice)
	id := h.seedObjectProduct(storageID, "data/x.csv", tokenAlice)
	if rec := h.upload(id, tokenAlice, "a,b"); rec.Code >= 300 {
		t.Fatalf("upload: %d %s", rec.Code, rec.Body.String())
	}
	verified := func() bool {
		p := h.mustDo(http.MethodGet, "/api/v1/data-products/"+id, tokenAlice, nil, http.StatusOK)
		return p["sizeBytes"] != nil && p["verifiedAt"] != nil
	}
	if !verified() {
		t.Fatal("upload recorded no verification")
	}
	body := s3StorageBody("renamed", "bucket", cred)
	h.mustDo(http.MethodPut, "/api/v1/data-storages/"+storageID, tokenAlice, body, http.StatusOK)
	if !verified() {
		t.Error("renaming the storage forgot its product's verification")
	}
	body["config"] = map[string]any{"bucket": "bucket", "prefix": "elsewhere"}
	h.mustDo(http.MethodPut, "/api/v1/data-storages/"+storageID, tokenAlice, body, http.StatusOK)
	if verified() {
		t.Error("re-pointing the storage kept its product's verification")
	}
}

// Verify says what the owner can fix: an endpoint whose TLS certificate is not trusted is
// reported as such, not as a rejected credential.
func TestVerifyNamesAnUntrustedCertificate(t *testing.T) {
	h := newHarness(t)
	srv := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(srv.Close)
	cred := h.seedCredential("tls", tokenAlice)
	body := s3StorageBody("tls", "bucket", cred)
	body["config"] = map[string]any{"bucket": "bucket", "endpoint": srv.URL, "forcePathStyle": true}
	id := h.mustDo(http.MethodPost, "/api/v1/data-storages", tokenAlice, body, http.StatusCreated)["dataId"].(string)
	out := h.mustDo(http.MethodPost, "/api/v1/data-storages/"+id+"/verify", tokenAlice, nil, http.StatusOK)
	e, _ := out["error"].(map[string]any)
	if out["ok"] != false || e["class"] != "AUTH" || !strings.Contains(fmt.Sprint(e["message"]), "TLS certificate is not trusted") {
		t.Errorf("verify against an untrusted certificate = %v", out)
	}
}
