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
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	credmodel "github.com/apache/airavata/api/credentials/model"
	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/objectstore"
	"github.com/apache/airavata/internal/storage/storagetest"
	"github.com/apache/airavata/internal/storage/transfer"
)

// liveS3 opens a fresh bucket on the server named by AIRAVATA_TEST_S3_ENDPOINT (with
// AIRAVATA_TEST_S3_ACCESS_KEY and _SECRET_KEY), or skips.
func liveS3(t *testing.T, extra string) (storage.Driver, storage.Target) {
	t.Helper()
	endpoint := os.Getenv("AIRAVATA_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("AIRAVATA_TEST_S3_ENDPOINT not set")
	}
	key := credmodel.AWSAccessKey{AccessKeyID: os.Getenv("AIRAVATA_TEST_S3_ACCESS_KEY"), SecretAccessKey: os.Getenv("AIRAVATA_TEST_S3_SECRET_KEY")}
	liveCA(t)
	bucket := "airavata-" + strings.ToLower(strings.TrimSuffix(strings.TrimPrefix(storagetest.RandomRoot("t"), "t/conformance-"), "/"))
	if _, err := liveAdmin().CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	if ca := liveCA(t); ca != "" {
		quoted, _ := json.Marshal(ca)
		extra += `,"caBundle":` + string(quoted)
	}
	d := objectstore.S3()
	cfg, err := d.ParseConfig(json.RawMessage(`{"bucket":"` + bucket + `","endpoint":"` + endpoint + `","forcePathStyle":true` + extra + `}`))
	if err != nil {
		t.Fatal(err)
	}
	return d, storage.Target{Config: cfg, Secret: key}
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

// liveAdmin is a plain client of the live server, for looking behind the driver.
func liveAdmin() *s3.Client {
	return s3.NewFromConfig(aws.Config{Region: "us-east-1", HTTPClient: http.DefaultClient,
		Credentials: credentials.NewStaticCredentialsProvider(os.Getenv("AIRAVATA_TEST_S3_ACCESS_KEY"), os.Getenv("AIRAVATA_TEST_S3_SECRET_KEY"), "")},
		func(o *s3.Options) {
			o.BaseEndpoint = aws.String(os.Getenv("AIRAVATA_TEST_S3_ENDPOINT"))
			o.UsePathStyle = true
		})
}

// An aborted stream that went up in parts leaves no multipart upload in the bucket.
func TestS3AbortedStreamLeavesNoUpload(t *testing.T) {
	d, target := liveS3(t, "")
	objectstore.SetMultipartThreshold(d, 16<<20)
	ctx := context.Background()
	st, err := d.Open(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	w, err := st.NewWriter(ctx, "big/obj", storage.WriteOptions{Size: -1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(make([]byte, 17<<20)); err != nil {
		t.Fatalf("write: %v", err)
	}
	w.Abort()
	bucket := target.Config.(objectstore.S3Config).Bucket
	out, err := liveAdmin().ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Uploads) != 0 {
		t.Errorf("an aborted write left %d multipart upload(s) behind", len(out.Uploads))
	}
	if _, err := st.Stat(ctx, "big/obj"); storage.Classify(err) != storage.ErrNotFound {
		t.Errorf("an aborted write left an object: %v", err)
	}
}

func TestS3Conformance(t *testing.T) {
	d, target := liveS3(t, "")
	missing := target
	cfg := target.Config.(objectstore.S3Config)
	cfg.Bucket += "-missing"
	missing.Config = cfg
	storagetest.Run(t, d, target, storagetest.Options{Root: "root/", LargeSize: 12 << 20, MissingRoot: &missing})
}

func TestS3ConformanceWithPrefix(t *testing.T) {
	d, target := liveS3(t, `,"prefix":"confined"`)
	storagetest.Run(t, d, target, storagetest.Options{Root: "r/"})
	whole := target.Config.(objectstore.S3Config)
	whole.Prefix = ""
	st, err := d.Open(context.Background(), storage.Target{Config: whole, Secret: target.Secret})
	if err != nil {
		t.Fatal(err)
	}
	for info, err := range st.List(context.Background(), "", storage.ListOptions{}) {
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(info.Path, "confined/") {
			t.Errorf("key %q escaped the storage prefix", info.Path)
		}
	}
}

func crc32c(b []byte) string {
	var out [4]byte
	binary.BigEndian.PutUint32(out[:], crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli)))
	return base64.StdEncoding.EncodeToString(out[:])
}

// Parts arrive out of order and the server checks the whole-object CRC32C on completion.
func TestS3MultipartFullObjectChecksum(t *testing.T) {
	d, target := liveS3(t, "")
	ctx := context.Background()
	st, err := d.Open(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	mp := st.(storage.MultipartWriter)
	part := int(mp.PartLimits().MinPartSize)
	data := make([]byte, 2*part+1234)
	rand.Read(data)
	chunks := [][]byte{data[:part], data[part : 2*part], data[2*part:]}

	w, err := mp.NewMultipartWriter(ctx, "mp/obj", storage.WriteOptions{Size: int64(len(data))})
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{3, 1, 2} {
		if err := w.WritePart(ctx, n, bytes.NewReader(chunks[n-1]), int64(len(chunks[n-1]))); err != nil {
			t.Fatalf("part %d: %v", n, err)
		}
	}
	info, err := w.Commit(storage.Checksums{storage.CRC32C: crc32c(data)})
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	if info.Size != int64(len(data)) || info.Checksums[storage.CRC32C] != crc32c(data) {
		t.Errorf("committed %+v, want the size and the server's CRC32C", info)
	}
	if !w.(storage.PartVerifier).PartsVerified() {
		t.Error("the server acknowledged every part's checksum, yet the parts count as unchecked")
	}
	r, _, err := st.NewReader(ctx, "mp/obj", storage.ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var got bytes.Buffer
	got.ReadFrom(r)
	r.Close()
	if !bytes.Equal(got.Bytes(), data) {
		t.Error("multipart object differs")
	}

	// A wrong whole-object checksum must not produce an object.
	w, _ = mp.NewMultipartWriter(ctx, "mp/bad", storage.WriteOptions{})
	w.WritePart(ctx, 1, bytes.NewReader(chunks[2]), int64(len(chunks[2])))
	if _, err := w.Commit(storage.Checksums{storage.CRC32C: crc32c([]byte("other"))}); err == nil {
		t.Error("commit with a wrong CRC32C succeeded")
	}
	if _, err := st.Stat(ctx, "mp/bad"); err == nil {
		t.Error("an object exists after a rejected commit")
	}
}

// A single-stream write reports the CRC32C the server checked and keeps, which a relay
// then compares with what it streamed.
func TestS3StreamWriteClaimsTheServersChecksum(t *testing.T) {
	d, target := liveS3(t, "")
	ctx := context.Background()
	st, err := d.Open(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	data := []byte("a stream the server checks")
	w, err := st.NewWriter(ctx, "stream/obj", storage.WriteOptions{Size: int64(len(data))})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Abort()
	w.Write(data)
	info, err := w.Commit()
	if err != nil {
		t.Fatal(err)
	}
	if info.Checksums[storage.CRC32C] != crc32c(data) {
		t.Errorf("commit checksums = %v, want the server's CRC32C %s", info.Checksums, crc32c(data))
	}
	if _, ok := info.Checksums[storage.SHA256]; ok {
		t.Errorf("commit claims a SHA-256 the server never computed: %v", info.Checksums)
	}
	res, err := transfer.NewEngine(transfer.Limits{RequireChecksum: true}).Upload(ctx, bytes.NewReader(data), int64(len(data)), st, "stream/relayed")
	if err != nil || res.Verification != transfer.VerifiedChecksum {
		t.Errorf("relay to S3 = %v, %v; want CHECKSUM", res.Verification, err)
	}
}

// A folder marker that "Create folder" leaves in a real bucket is skipped by List and Browse.
func TestS3FolderMarkerInALiveBucket(t *testing.T) {
	d, target := liveS3(t, "")
	ctx := context.Background()
	bucket := target.Config.(objectstore.S3Config).Bucket
	for _, k := range []string{"in/", "in/a.txt"} {
		if _, err := liveAdmin().PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(k), Body: strings.NewReader(strings.TrimPrefix(k, "in/"))}); err != nil {
			t.Fatal(err)
		}
	}
	st, err := d.Open(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var listed []string
	for o, err := range st.List(ctx, "in/", storage.ListOptions{}) {
		if err != nil {
			t.Fatal(err)
		}
		listed = append(listed, o.Path)
	}
	if len(listed) != 1 || listed[0] != "in/a.txt" {
		t.Errorf("List = %v, want only in/a.txt", listed)
	}
	page, err := st.(storage.Browser).Browse(ctx, "in/", storage.BrowseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Objects) != 1 || page.Objects[0].Path != "in/a.txt" {
		t.Errorf("Browse objects = %+v, want only in/a.txt", page.Objects)
	}
}
