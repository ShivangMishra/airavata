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
	"net/http"
	"os"
	"strconv"
	"testing"

	"github.com/google/uuid"
)

// Verify of an SCP storage whose rootPath does not exist answers NOT_FOUND (needs AIRAVATA_TEST_SSH_*).
func TestSCPStorageVerifyReportsAMissingRootPath(t *testing.T) {
	host := os.Getenv("AIRAVATA_TEST_SSH_HOST")
	if host == "" {
		t.Skip("AIRAVATA_TEST_SSH_HOST not set")
	}
	key, err := os.ReadFile(os.Getenv("AIRAVATA_TEST_SSH_KEY_FILE"))
	if err != nil {
		t.Fatalf("read key: %v", err)
	}
	port, _ := strconv.Atoi(os.Getenv("AIRAVATA_TEST_SSH_PORT"))
	h := newHarness(t)
	h.withObjectStore()
	cred := h.mustDo(http.MethodPost, "/api/v1/ssh-credentials", tokenAlice, map[string]any{
		"sshCredentialName": "live", "publicKey": "ssh-ed25519 AAAA", "privateKey": string(key),
	}, http.StatusCreated)["sshCredentialId"].(string)
	verify := func(rootPath string) map[string]any {
		config := map[string]any{"host": host, "port": port, "loginUser": os.Getenv("AIRAVATA_TEST_SSH_USER")}
		if rootPath != "" {
			config["rootPath"] = rootPath
		}
		id := h.mustDo(http.MethodPost, "/api/v1/data-storages", tokenAlice, map[string]any{
			"dataName": "live-" + uuid.NewString()[:8], "kind": "SCP", "sshCredentialId": cred, "config": config,
		}, http.StatusCreated)["dataId"].(string)
		return h.mustDo(http.MethodPost, "/api/v1/data-storages/"+id+"/verify", tokenAlice, nil, http.StatusOK)
	}

	if out := verify(os.Getenv("AIRAVATA_TEST_SSH_ROOT")); out["ok"] != true {
		t.Errorf("verify of an existing root = %v", out)
	}
	out := verify("airavata-missing-" + uuid.NewString())
	if e, _ := out["error"].(map[string]any); out["ok"] != false || e["class"] != "NOT_FOUND" {
		t.Errorf("verify of a missing rootPath = %v, want NOT_FOUND", out)
	}
}
