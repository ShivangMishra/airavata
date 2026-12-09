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
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// An S3 storage registered through the API moves a product's bytes through the real
// driver, authenticated with the registered credential. Needs AIRAVATA_TEST_S3_ENDPOINT.
func TestS3StorageEndToEnd(t *testing.T) {
	endpoint := os.Getenv("AIRAVATA_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("AIRAVATA_TEST_S3_ENDPOINT not set")
	}
	access, secret := os.Getenv("AIRAVATA_TEST_S3_ACCESS_KEY"), os.Getenv("AIRAVATA_TEST_S3_SECRET_KEY")
	ca := liveCA(t)
	bucket := "airavata-e2e-" + strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-"))[:20]
	admin := s3.NewFromConfig(aws.Config{Region: "us-east-1", HTTPClient: http.DefaultClient, Credentials: credentials.NewStaticCredentialsProvider(access, secret, "")},
		func(o *s3.Options) { o.BaseEndpoint = aws.String(endpoint); o.UsePathStyle = true })
	admin.CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: aws.String(bucket)})

	h := newHarness(t)
	cred := h.mustDo(http.MethodPost, "/api/v1/credentials", tokenAlice, map[string]any{
		"credentialName": "s3", "kind": "AWS_ACCESS_KEY",
		"secret": map[string]any{"accessKeyId": access, "secretAccessKey": secret},
	}, http.StatusCreated)["credentialId"].(string)
	storageID := h.mustDo(http.MethodPost, "/api/v1/data-storages", tokenAlice, map[string]any{
		"dataName": "bucket", "kind": "S3", "credentialId": cred,
		"config": map[string]any{"bucket": bucket, "endpoint": endpoint, "forcePathStyle": true, "prefix": "lab", "caBundle": ca},
	}, http.StatusCreated)["dataId"].(string)
	productID := h.mustDo(http.MethodPost, "/api/v1/data-products", tokenAlice, map[string]any{
		"dataName": "x", "isFile": true, "path": "runs/x.csv", "dataStorageId": storageID,
	}, http.StatusCreated)["dataId"].(string)

	if rec := h.upload(productID, tokenAlice, "a,b\n1,2\n"); rec.Code >= 300 {
		t.Fatalf("upload: %d %s", rec.Code, rec.Body.String())
	}
	out, err := admin.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("lab/runs/x.csv")})
	if err != nil {
		t.Fatalf("object not at lab/runs/x.csv: %v", err)
	}
	body, _ := io.ReadAll(out.Body)
	if string(body) != "a,b\n1,2\n" {
		t.Errorf("object = %q", body)
	}
	rec := h.download(productID, tokenAlice)
	if got, _ := io.ReadAll(rec.Body); rec.Code != http.StatusOK || string(got) != "a,b\n1,2\n" {
		t.Errorf("download: %d %q", rec.Code, got)
	}

	verified := h.mustDo(http.MethodPost, "/api/v1/data-storages/"+storageID+"/verify", tokenAlice, nil, http.StatusOK)
	if verified["ok"] != true || verified["signedReads"] != true || verified["uploadPlans"] != true {
		t.Errorf("storage verify = %v", verified)
	}
	listing := h.mustDo(http.MethodGet, "/api/v1/data-storages/"+storageID+"/objects?prefix=runs/", tokenAlice, nil, http.StatusOK)
	if objs, _ := listing["objects"].([]any); len(objs) != 1 || objs[0].(map[string]any)["path"] != "runs/x.csv" {
		t.Errorf("listing = %v", listing)
	}

	// A READ grantee downloads straight from the bucket without seeing the credential.
	h.shareWithUser("data-products", productID, "bob", "READ", tokenAlice)
	get := h.mustDo(http.MethodPost, "/api/v1/data-products/"+productID+"/download-url", tokenBob, nil, http.StatusOK)
	resp, err := http.Get(get["url"].(string))
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(got) != "a,b\n1,2\n" {
		t.Errorf("signed download: %d %q", resp.StatusCode, got)
	}
	if cd := resp.Header.Get("Content-Disposition"); !strings.HasPrefix(cd, "attachment") || !strings.Contains(cd, "x.csv") {
		t.Errorf("signed download Content-Disposition = %q; want an attachment named x.csv", cd)
	}

	// A product whose object is missing gets 404, not a URL that fails in the browser.
	missing := h.mustDo(http.MethodPost, "/api/v1/data-products", tokenAlice, map[string]any{
		"dataName": "gone", "isFile": true, "path": "runs/missing.csv", "dataStorageId": storageID,
	}, http.StatusCreated)["dataId"].(string)
	h.mustDo(http.MethodPost, "/api/v1/data-products/"+missing+"/download-url", tokenAlice, nil, http.StatusNotFound)

	// An upload the storage cannot take is refused with Airavata's own reason.
	if rec := h.do(http.MethodPost, "/api/v1/data-products/"+productID+"/upload-url", tokenAlice,
		map[string]any{"size": int64(6) << 40}); rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "exceeds the storage's maximum") {
		t.Errorf("upload plan past S3's largest object: %d %s; want 400 saying why", rec.Code, rec.Body.String())
	}

	// The same READ grantee may not plan, sign, complete or abort an upload.
	base := "/api/v1/data-products/" + productID
	h.mustDo(http.MethodPost, base+"/upload-url", tokenBob, map[string]any{"size": 3}, http.StatusForbidden)
	parts := map[string]any{"parts": []map[string]any{{"number": 1, "size": 3, "crc32c": "AAAAAA=="}}}
	h.mustDo(http.MethodPost, base+"/upload-url/u1/parts", tokenBob, parts, http.StatusForbidden)
	h.mustDo(http.MethodPost, base+"/upload-url/u1/complete", tokenBob,
		map[string]any{"parts": []map[string]any{{"number": 1, "etag": "e"}}}, http.StatusForbidden)
	h.mustDo(http.MethodDelete, base+"/upload-url/u1", tokenBob, nil, http.StatusForbidden)

	content := "x,y\n3,4\n"
	plan := h.mustDo(http.MethodPost, "/api/v1/data-products/"+productID+"/upload-url", tokenAlice,
		map[string]any{"size": len(content)}, http.StatusOK)
	put := plan["put"].(map[string]any)
	req, _ := http.NewRequest(put["method"].(string), put["url"].(string), strings.NewReader(content))
	for name, v := range put["headers"].(map[string]any) {
		if !strings.EqualFold(name, "Content-Length") {
			req.Header.Set(name, v.(string))
		}
	}
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if plan["kind"] != "SINGLE_PUT" || resp.StatusCode != http.StatusOK {
		t.Fatalf("signed upload: plan %v, status %d", plan, resp.StatusCode)
	}
	product := h.mustDo(http.MethodPost, plan["verifyUrl"].(string), tokenAlice, nil, http.StatusOK)
	if product["sizeBytes"] != float64(len(content)) {
		t.Errorf("verified product = %v", product)
	}
}

// liveCA is the PEM in AIRAVATA_TEST_S3_CA_FILE, for a server over TLS with a private CA,
// which the test's own HTTP clients are made to trust too.
func liveCA(t *testing.T) string {
	t.Helper()
	file := os.Getenv("AIRAVATA_TEST_S3_CA_FILE")
	if file == "" {
		return ""
	}
	pem, err := os.ReadFile(file)
	if err != nil {
		t.Fatalf("read CA: %v", err)
	}
	trustCA.Do(func() {
		pool, _ := x509.SystemCertPool()
		if pool == nil {
			pool = x509.NewCertPool()
		}
		pool.AppendCertsFromPEM(pem)
		http.DefaultTransport.(*http.Transport).TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	})
	return string(pem)
}

var trustCA sync.Once
