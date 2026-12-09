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

package service

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"sort"
	"strings"
	"time"

	model "github.com/apache/airavata/api/credentials/model"
)

// parsedSecret is a validated secret: the typed value drivers use, what a response may
// show of it, and when it expires if the secret says.
type parsedSecret struct {
	value     any
	public    model.PublicAttrs
	expiresAt *int64
}

// kindSpec validates and decodes one kind's secret. The map below is the only place
// credential kinds are listed.
type kindSpec func(raw []byte) (parsedSecret, error)

var kinds = map[model.Kind]kindSpec{
	model.KindAWSAccessKey:          parseAWSAccessKey,
	model.KindGCPServiceAccountKey:  parseGCPServiceAccountKey,
	model.KindAzureStorageSharedKey: parseAzureSharedKey,
	model.KindAzureStorageSAS:       parseAzureSAS,
	model.KindAzureServicePrincipal: parseAzureServicePrincipal,
}

// Kinds lists the credential kinds this server accepts, sorted.
func Kinds() []model.Kind {
	out := make([]model.Kind, 0, len(kinds))
	for k := range kinds {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func parseSecret(kind model.Kind, raw []byte) (parsedSecret, error) {
	spec, ok := kinds[kind]
	if !ok {
		return parsedSecret{}, fmt.Errorf("unknown credential kind %q", kind)
	}
	return spec(raw)
}

func strictDecode(raw []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("secret is not a valid object for this kind: %v", err)
	}
	return nil
}

func required(fields map[string]string) error {
	var missing []string
	for name, v := range fields {
		if strings.TrimSpace(v) == "" {
			missing = append(missing, name)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	sort.Strings(missing)
	return fmt.Errorf("secret is missing %s", strings.Join(missing, ", "))
}

func parseAWSAccessKey(raw []byte) (parsedSecret, error) {
	var s model.AWSAccessKey
	if err := strictDecode(raw, &s); err != nil {
		return parsedSecret{}, err
	}
	if err := required(map[string]string{"accessKeyId": s.AccessKeyID, "secretAccessKey": s.SecretAccessKey}); err != nil {
		return parsedSecret{}, err
	}
	return parsedSecret{value: s, public: model.PublicAttrs{"accessKeyId": s.AccessKeyID}}, nil
}

// parseGCPServiceAccountKey accepts only a service-account key. Other credential
// configurations (external_account, impersonated_service_account, authorized_user) can
// name URLs and executables the server would then fetch or run.
func parseGCPServiceAccountKey(raw []byte) (parsedSecret, error) {
	var key struct {
		Type         string `json:"type"`
		ProjectID    string `json:"project_id"`
		PrivateKeyID string `json:"private_key_id"`
		PrivateKey   string `json:"private_key"`
		ClientEmail  string `json:"client_email"`
	}
	if err := json.Unmarshal(raw, &key); err != nil {
		return parsedSecret{}, fmt.Errorf("secret is not a GCP service-account key: %v", err)
	}
	if key.Type != "service_account" {
		return parsedSecret{}, errors.New(`only GCP keys with "type": "service_account" are accepted`)
	}
	if err := required(map[string]string{"private_key": key.PrivateKey, "client_email": key.ClientEmail}); err != nil {
		return parsedSecret{}, err
	}
	value := model.GCPServiceAccountKey{JSON: append([]byte(nil), raw...), ClientEmail: key.ClientEmail, ProjectID: key.ProjectID}
	public := model.PublicAttrs{"clientEmail": key.ClientEmail}
	if key.ProjectID != "" {
		public["projectId"] = key.ProjectID
	}
	if key.PrivateKeyID != "" {
		public["privateKeyId"] = key.PrivateKeyID
	}
	return parsedSecret{value: value, public: public}, nil
}

func parseAzureSharedKey(raw []byte) (parsedSecret, error) {
	var s model.AzureStorageSharedKey
	if err := strictDecode(raw, &s); err != nil {
		return parsedSecret{}, err
	}
	if err := required(map[string]string{"accountName": s.AccountName, "accountKey": s.AccountKey}); err != nil {
		return parsedSecret{}, err
	}
	key, err := base64.StdEncoding.DecodeString(s.AccountKey)
	if err != nil {
		return parsedSecret{}, errors.New("accountKey is not base64")
	}
	sum := sha256.Sum256(key)
	return parsedSecret{value: s, public: model.PublicAttrs{
		"accountName":    s.AccountName,
		"keyFingerprint": "sha256:" + hex.EncodeToString(sum[:8]),
	}}, nil
}

func parseAzureSAS(raw []byte) (parsedSecret, error) {
	var s model.AzureStorageSAS
	if err := strictDecode(raw, &s); err != nil {
		return parsedSecret{}, err
	}
	s.SASToken = strings.TrimPrefix(strings.TrimSpace(s.SASToken), "?")
	if err := required(map[string]string{"accountName": s.AccountName, "sasToken": s.SASToken}); err != nil {
		return parsedSecret{}, err
	}
	q, err := url.ParseQuery(s.SASToken)
	if err != nil || q.Get("sig") == "" {
		return parsedSecret{}, errors.New("sasToken is not a SAS query string with a signature")
	}
	public := model.PublicAttrs{"accountName": s.AccountName}
	if sp := q.Get("sp"); sp != "" {
		public["permissions"] = sp
	}
	out := parsedSecret{value: s, public: public}
	if se := q.Get("se"); se != "" {
		t, err := parseSASTime(se)
		if err != nil {
			return parsedSecret{}, errors.New("sasToken has an unreadable expiry (se)")
		}
		ms := t.UnixMilli()
		out.expiresAt = &ms
	}
	return out, nil
}

func parseSASTime(v string) (time.Time, error) {
	for _, layout := range []string{time.RFC3339, "2006-01-02T15:04Z", "2006-01-02"} {
		if t, err := time.Parse(layout, v); err == nil {
			return t, nil
		}
	}
	return time.Time{}, errors.New("unrecognised time")
}

func parseAzureServicePrincipal(raw []byte) (parsedSecret, error) {
	var s model.AzureServicePrincipal
	if err := strictDecode(raw, &s); err != nil {
		return parsedSecret{}, err
	}
	if err := required(map[string]string{"tenantId": s.TenantID, "clientId": s.ClientID, "clientSecret": s.ClientSecret}); err != nil {
		return parsedSecret{}, err
	}
	return parsedSecret{value: s, public: model.PublicAttrs{"tenantId": s.TenantID, "clientId": s.ClientID}}, nil
}
