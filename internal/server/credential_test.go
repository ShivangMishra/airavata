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
	"net/http"
	"strings"
	"testing"

	credmodel "github.com/apache/airavata/api/credentials/model"
)

func awsCredentialBody(name, secretKey string) map[string]any {
	return map[string]any{
		"credentialName": name,
		"kind":           "AWS_ACCESS_KEY",
		"secret":         map[string]any{"accessKeyId": "AKIAEXAMPLE", "secretAccessKey": secretKey},
	}
}

func (h *harness) seedCredential(name, token string) string {
	h.t.Helper()
	out := h.mustDo(http.MethodPost, "/api/v1/credentials", token, awsCredentialBody(name, "s3cr3t-value"), http.StatusCreated)
	return out["credentialId"].(string)
}

// A credential's secret goes in and never comes back out, while what identifies it does.
func TestCredentialSecretIsWriteOnly(t *testing.T) {
	h := newHarness(t)

	rec := h.do(http.MethodPost, "/api/v1/credentials", tokenAlice, awsCredentialBody("aws", "s3cr3t-value"))
	if rec.Code != http.StatusCreated {
		t.Fatalf("create: status = %d\n%s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "s3cr3t-value") {
		t.Fatalf("create response leaks the secret: %s", rec.Body.String())
	}
	list := h.list("/api/v1/credentials", tokenAlice)
	if len(list) != 1 {
		t.Fatalf("list = %v, want one credential", list)
	}
	public, _ := list[0]["public"].(map[string]any)
	if public["accessKeyId"] != "AKIAEXAMPLE" {
		t.Errorf("public attrs = %v, want the access key id", public)
	}
	id := list[0]["credentialId"].(string)
	if got := h.do(http.MethodGet, "/api/v1/credentials/"+id, tokenAlice, nil).Body.String(); strings.Contains(got, "s3cr3t-value") {
		t.Errorf("get leaks the secret: %s", got)
	}

	// A blank secret on update keeps the stored one; the secret is reachable through Access.Open only.
	h.mustDo(http.MethodPut, "/api/v1/credentials/"+id, tokenAlice,
		map[string]any{"credentialName": "renamed", "kind": "AWS_ACCESS_KEY"}, http.StatusOK)
	opened, err := h.svcs.CredentialAccess.Open(context.Background(), id)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if key := opened.(credmodel.AWSAccessKey); key.SecretAccessKey != "s3cr3t-value" {
		t.Errorf("secret after a blank update = %q, want it unchanged", key.SecretAccessKey)
	}
}

// Credentials are the owner's alone: another user and an admin are both refused, and an
// anonymous caller is unauthenticated.
func TestCredentialIsOwnerOnly(t *testing.T) {
	h := newHarness(t)
	id := h.seedCredential("aws", tokenAlice)

	for _, token := range []string{tokenBob, tokenAdmin} {
		h.mustDo(http.MethodGet, "/api/v1/credentials/"+id, token, nil, http.StatusForbidden)
		h.mustDo(http.MethodPut, "/api/v1/credentials/"+id, token, awsCredentialBody("x", "y"), http.StatusForbidden)
		h.mustDo(http.MethodDelete, "/api/v1/credentials/"+id, token, nil, http.StatusForbidden)
		if got := h.list("/api/v1/credentials", token); len(got) != 0 {
			t.Errorf("another caller lists %v", got)
		}
	}
	for _, path := range []string{"/api/v1/credentials", "/api/v1/credentials/" + id} {
		if rec := h.do(http.MethodGet, path, "", nil); rec.Code != http.StatusUnauthorized {
			t.Errorf("anonymous GET %s: status = %d, want 401", path, rec.Code)
		}
	}
	h.mustDo(http.MethodDelete, "/api/v1/credentials/"+id, tokenAlice, nil, http.StatusNoContent)
	h.mustDo(http.MethodGet, "/api/v1/credentials/"+id, tokenAlice, nil, http.StatusNotFound)
}

// Only a GCP service-account key is accepted: other credential configurations can name
// URLs or programs the server would fetch or run.
func TestCredentialRejectsNonServiceAccountGCPKeys(t *testing.T) {
	h := newHarness(t)
	for _, typ := range []string{"external_account", "impersonated_service_account", "authorized_user", ""} {
		body := map[string]any{"credentialName": "gcp", "kind": "GCP_SERVICE_ACCOUNT_KEY", "secret": map[string]any{
			"type": typ, "client_email": "a@b.iam.gserviceaccount.com", "private_key": "k",
			"credential_source": map[string]any{"executable": map[string]any{"command": "/bin/sh"}},
		}}
		h.mustDo(http.MethodPost, "/api/v1/credentials", tokenAlice, body, http.StatusBadRequest)
	}
	ok := map[string]any{"credentialName": "gcp", "kind": "GCP_SERVICE_ACCOUNT_KEY", "secret": map[string]any{
		"type": "service_account", "project_id": "p", "client_email": "a@p.iam.gserviceaccount.com", "private_key": "k",
	}}
	out := h.mustDo(http.MethodPost, "/api/v1/credentials", tokenAlice, ok, http.StatusCreated)
	if public := out["public"].(map[string]any); public["clientEmail"] != "a@p.iam.gserviceaccount.com" {
		t.Errorf("public = %v, want the service-account e-mail", public)
	}
}

// Malformed secrets, unknown kinds and a kind change are refused before anything is stored.
func TestCredentialValidation(t *testing.T) {
	h := newHarness(t)
	h.mustDo(http.MethodPost, "/api/v1/credentials", tokenAlice,
		map[string]any{"credentialName": "x", "kind": "KUBECONFIG", "secret": map[string]any{"a": "b"}}, http.StatusBadRequest)
	h.mustDo(http.MethodPost, "/api/v1/credentials", tokenAlice,
		map[string]any{"credentialName": "x", "kind": "AWS_ACCESS_KEY"}, http.StatusBadRequest)
	h.mustDo(http.MethodPost, "/api/v1/credentials", tokenAlice,
		map[string]any{"credentialName": "x", "kind": "AWS_ACCESS_KEY", "secret": map[string]any{"accessKeyId": "a", "secretAccessKey": "b", "extra": "c"}}, http.StatusBadRequest)
	h.mustDo(http.MethodPost, "/api/v1/credentials", tokenAlice,
		map[string]any{"credentialName": "x", "kind": "AZURE_STORAGE_SAS", "secret": map[string]any{"accountName": "acct", "sasToken": "sv=2022&sp=r"}}, http.StatusBadRequest)

	h.mustDo(http.MethodPost, "/api/v1/credentials", tokenAlice,
		map[string]any{"credentialName": strings.Repeat("n", 256), "kind": "AWS_ACCESS_KEY", "secret": map[string]any{"accessKeyId": "a", "secretAccessKey": "b"}}, http.StatusBadRequest)

	sas := h.mustDo(http.MethodPost, "/api/v1/credentials", tokenAlice, map[string]any{"credentialName": "sas", "kind": "AZURE_STORAGE_SAS",
		"secret": map[string]any{"accountName": "acct", "sasToken": "?sv=2022-11-02&sp=rl&se=2030-01-01T00:00:00Z&sig=abc"}}, http.StatusCreated)
	if sas["expiresAt"] == nil {
		t.Errorf("SAS credential has no expiresAt: %v", sas)
	}
	h.mustDo(http.MethodPut, "/api/v1/credentials/"+sas["credentialId"].(string), tokenAlice,
		awsCredentialBody("sas", "x"), http.StatusBadRequest)
}
