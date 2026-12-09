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
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	credmodel "github.com/apache/airavata/api/credentials/model"
	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/transfer"
)

func TestS3ParseConfig(t *testing.T) {
	d := S3()
	good := map[string]S3Config{
		`{"bucket":"b","region":"eu-west-1"}`:                                 {Bucket: "b", Region: "eu-west-1"},
		`{"bucket":"b","endpoint":"https://s3.example.org/"}`:                 {Bucket: "b", Region: "us-east-1", Endpoint: "https://s3.example.org"},
		`{"bucket":"b","region":"r","prefix":"lab/data"}`:                     {Bucket: "b", Region: "r", Prefix: "lab/data/"},
		`{"bucket":"b","region":"r","sse":{"mode":"aws:kms","kmsKeyId":"k"}}`: {Bucket: "b", Region: "r", SSE: &SSE{Mode: "aws:kms", KMSKeyID: "k"}},
	}
	for raw, want := range good {
		got, err := d.ParseConfig(json.RawMessage(raw))
		if err != nil {
			t.Errorf("%s: %v", raw, err)
			continue
		}
		a, _ := json.Marshal(got)
		b, _ := json.Marshal(want)
		if string(a) != string(b) {
			t.Errorf("%s = %s, want %s", raw, a, b)
		}
	}
	for _, raw := range []string{
		`{"region":"r"}`,
		`{"bucket":"a/b","region":"r"}`,
		`{"bucket":"b"}`,
		`{"bucket":"b","region":"r","secretAccessKey":"x"}`,
		`{"bucket":"b","endpoint":"ftp://h"}`,
		`{"bucket":"b","endpoint":"https://user:pw@h"}`,
		`{"bucket":"b","endpoint":"https://h/path"}`,
		`{"bucket":"b","region":"r","prefix":"../up"}`,
		`{"bucket":"b","region":"r","caBundle":"not pem"}`,
		`{"bucket":"b","region":"r","sse":{"mode":"none"}}`,
		`{"bucket":"b","region":"r","sse":{"mode":"AES256","kmsKeyId":"k"}}`,
	} {
		if _, err := d.ParseConfig(json.RawMessage(raw)); err == nil {
			t.Errorf("%s: accepted", raw)
		}
	}
}

// recorder is a fake S3 endpoint that answers every request 404 and records it.
type recorder struct {
	mu   sync.Mutex
	reqs []*http.Request
}

func (r *recorder) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	r.reqs = append(r.reqs, req.Clone(context.Background()))
	r.mu.Unlock()
	w.WriteHeader(http.StatusNotFound)
}

// The server's own AWS identity, proxy and endpoint in the environment must never reach
// a user's storage: only the storage's credential (or none) is presented.
func TestS3IgnoresAmbientConfiguration(t *testing.T) {
	rec := &recorder{}
	srv := httptest.NewServer(rec)
	t.Cleanup(srv.Close)
	for k, v := range map[string]string{
		"AWS_ACCESS_KEY_ID": "AKIAAMBIENT", "AWS_SECRET_ACCESS_KEY": "ambient", "AWS_SESSION_TOKEN": "ambient",
		"AWS_PROFILE": "ambient", "AWS_REGION": "ap-south-1", "AWS_ENDPOINT_URL": "http://ambient.invalid",
		"AWS_ENDPOINT_URL_S3": "http://ambient.invalid", "AWS_EC2_METADATA_DISABLED": "false",
		"HTTP_PROXY": "http://proxy.invalid", "HTTPS_PROXY": "http://proxy.invalid", "AWS_CONFIG_FILE": "/nonexistent",
	} {
		t.Setenv(k, v)
	}
	d := S3()
	cfg, err := d.ParseConfig(json.RawMessage(`{"bucket":"b","endpoint":"` + srv.URL + `","forcePathStyle":true}`))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		secret any
		check  func(auth string) bool
	}{
		{"static key", credmodel.AWSAccessKey{AccessKeyID: "AKIASTORAGE", SecretAccessKey: "s"}, func(a string) bool {
			return strings.Contains(a, "Credential=AKIASTORAGE/") && strings.Contains(a, "/us-east-1/s3/")
		}},
		{"anonymous", nil, func(a string) bool { return a == "" }},
	} {
		rec.mu.Lock()
		rec.reqs = nil
		rec.mu.Unlock()
		st, err := d.Open(ctx, storage.Target{Config: cfg, Secret: tc.secret})
		if err != nil {
			t.Fatalf("%s: open: %v", tc.name, err)
		}
		if _, err := st.Stat(ctx, "obj"); !errors.Is(err, storage.ErrNotFound) {
			t.Errorf("%s: stat err = %v, want ErrNotFound from the configured endpoint", tc.name, err)
		}
		st.Close()
		rec.mu.Lock()
		if len(rec.reqs) == 0 {
			t.Fatalf("%s: the configured endpoint saw no request", tc.name)
		}
		for _, r := range rec.reqs {
			if auth := r.Header.Get("Authorization"); !tc.check(auth) {
				t.Errorf("%s: Authorization = %q", tc.name, auth)
			}
			if r.Header.Get("X-Amz-Security-Token") != "" {
				t.Errorf("%s: an ambient session token was sent", tc.name)
			}
		}
		rec.mu.Unlock()
	}
}

// A redirecting endpoint must not bounce a signed request to another host.
func TestS3DoesNotFollowRedirects(t *testing.T) {
	target := &recorder{}
	elsewhere := httptest.NewServer(target)
	t.Cleanup(elsewhere.Close)
	bouncer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, elsewhere.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(bouncer.Close)
	d := S3()
	cfg, _ := d.ParseConfig(json.RawMessage(`{"bucket":"b","endpoint":"` + bouncer.URL + `","forcePathStyle":true}`))
	st, err := d.Open(context.Background(), storage.Target{Config: cfg,
		Secret: credmodel.AWSAccessKey{AccessKeyID: "AKIA", SecretAccessKey: "s", SessionToken: "tok"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Stat(context.Background(), "obj"); err == nil {
		t.Error("stat through a redirect succeeded")
	}
	target.mu.Lock()
	defer target.mu.Unlock()
	if len(target.reqs) != 0 {
		t.Errorf("the redirect target received %d request(s)", len(target.reqs))
	}
}

func TestS3RejectsOtherSecrets(t *testing.T) {
	d := S3()
	cfg, _ := d.ParseConfig(json.RawMessage(`{"bucket":"b","region":"r"}`))
	if _, err := d.Open(context.Background(), storage.Target{Config: cfg, Secret: credmodel.AzureStorageSAS{}}); err == nil {
		t.Error("opened S3 with an Azure SAS")
	}
}

func TestS3RequesterPaysHeader(t *testing.T) {
	rec := &recorder{}
	srv := httptest.NewServer(rec)
	t.Cleanup(srv.Close)
	d := S3()
	cfg, _ := d.ParseConfig(json.RawMessage(`{"bucket":"b","endpoint":"` + srv.URL + `","forcePathStyle":true,"requesterPays":true}`))
	st, err := d.Open(context.Background(), storage.Target{Config: cfg})
	if err != nil {
		t.Fatal(err)
	}
	st.Stat(context.Background(), "obj")
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.reqs) == 0 || rec.reqs[0].Header.Get("X-Amz-Request-Payer") != "requester" {
		t.Errorf("requests = %v, want x-amz-request-payer", rec.reqs)
	}
}

// Each open builds its own connection pool; closing the store closes its idle
// connections rather than leaving them open until the idle timeout.
func TestS3CloseReleasesConnections(t *testing.T) {
	closed := make(chan struct{}, 8)
	srv := httptest.NewUnstartedServer(&recorder{})
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateClosed {
			closed <- struct{}{}
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	d := S3()
	cfg, _ := d.ParseConfig(json.RawMessage(`{"bucket":"b","endpoint":"` + srv.URL + `","forcePathStyle":true}`))
	st, err := d.Open(context.Background(), storage.Target{Config: cfg})
	if err != nil {
		t.Fatal(err)
	}
	st.Stat(context.Background(), "obj")
	if err := st.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("the store's connection stayed open after Close")
	}
}

// fakeMultipartS3 answers the calls of a multipart upload, refusing a full-object
// checksum type as some S3-compatible servers do.
func fakeMultipartS3(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodPost && q.Has("uploads"):
			if r.Header.Get("X-Amz-Checksum-Type") != "" {
				w.WriteHeader(http.StatusBadRequest)
				w.Write([]byte(`<Error><Code>InvalidRequest</Code><Message>no checksum type</Message></Error>`))
				return
			}
			w.Write([]byte(`<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><UploadId>u1</UploadId></InitiateMultipartUploadResult>`))
		case r.Method == http.MethodPut && q.Has("partNumber"):
			io.Copy(io.Discard, r.Body)
			w.Header().Set("ETag", `"p`+q.Get("partNumber")+`"`)
		case r.Method == http.MethodPost && q.Has("uploadId"):
			io.Copy(io.Discard, r.Body)
			w.Write([]byte(`<CompleteMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><ETag>"x-2"</ETag></CompleteMultipartUploadResult>`))
		case r.Method == http.MethodHead:
			w.Header().Set("Content-Length", "10")
			w.Header().Set("ETag", `"x-2"`)
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
		default:
			w.WriteHeader(http.StatusNotImplemented)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// A server that takes no full-object checksum and acknowledges no part checksum proves
// neither: the commit reports no whole-object checksum and no checked parts.
func TestS3MultipartWithoutFullObjectChecksumClaimsNone(t *testing.T) {
	srv := fakeMultipartS3(t)
	d := S3()
	cfg, _ := d.ParseConfig(json.RawMessage(`{"bucket":"b","endpoint":"` + srv.URL + `","forcePathStyle":true}`))
	st, err := d.Open(context.Background(), storage.Target{Config: cfg,
		Secret: credmodel.AWSAccessKey{AccessKeyID: "AKIA", SecretAccessKey: "s"}})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	w, err := st.(storage.MultipartWriter).NewMultipartWriter(context.Background(), "k", storage.WriteOptions{Size: 10})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	for n, chunk := range []string{"01234", "56789"} {
		if err := w.WritePart(context.Background(), n+1, strings.NewReader(chunk), 5); err != nil {
			t.Fatalf("part %d: %v", n+1, err)
		}
	}
	info, err := w.Commit(storage.Checksums{storage.CRC32C: "AAAAAA=="})
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	if got := info.Checksums[storage.CRC32C]; got != "" {
		t.Errorf("commit reported CRC32C %q, which the server never checked", got)
	}
	if w.(storage.PartVerifier).PartsVerified() {
		t.Error("parts the server acknowledged without a checksum count as checked")
	}
}

// An aborted stream large enough to go up in parts aborts its multipart upload on S3,
// although the writer's own context is cancelled by then.
func TestS3AbortedStreamAbortsItsMultipartUpload(t *testing.T) {
	aborted := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		io.Copy(io.Discard, r.Body)
		switch {
		case r.Method == http.MethodPost && q.Has("uploads"):
			w.Write([]byte(`<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><UploadId>u1</UploadId></InitiateMultipartUploadResult>`))
		case r.Method == http.MethodPut && q.Has("partNumber"):
			w.Header().Set("ETag", `"p`+q.Get("partNumber")+`"`)
		case r.Method == http.MethodDelete && q.Has("uploadId"):
			aborted <- q.Get("uploadId")
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotImplemented)
		}
	}))
	t.Cleanup(srv.Close)
	d := S3()
	SetMultipartThreshold(d, 16<<20)
	cfg, _ := d.ParseConfig(json.RawMessage(`{"bucket":"b","endpoint":"` + srv.URL + `","forcePathStyle":true}`))
	st, err := d.Open(context.Background(), storage.Target{Config: cfg,
		Secret: credmodel.AWSAccessKey{AccessKeyID: "AKIA", SecretAccessKey: "s"}})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	w, err := st.NewWriter(context.Background(), "k", storage.WriteOptions{Size: -1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(make([]byte, 17<<20)); err != nil {
		t.Fatalf("write: %v", err)
	}
	w.Abort()
	select {
	case id := <-aborted:
		if id != "u1" {
			t.Errorf("aborted upload %q, want u1", id)
		}
	default:
		t.Error("the multipart upload was never aborted")
	}
}

// Over HTTPS a custom endpoint gets checksums in headers, never an aws-chunked trailer.
func TestS3CustomEndpointSendsChecksumHeaders(t *testing.T) {
	type put struct{ encoding, trailer, crc32, crc32c string }
	var mu sync.Mutex
	var puts []put
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodPut:
			mu.Lock()
			puts = append(puts, put{r.Header.Get("Content-Encoding"), r.Header.Get("X-Amz-Trailer"),
				r.Header.Get("X-Amz-Checksum-Crc32"), r.Header.Get("X-Amz-Checksum-Crc32c")})
			mu.Unlock()
			io.Copy(io.Discard, r.Body)
			w.Header().Set("ETag", `"e"`)
		case r.Method == http.MethodPost && q.Has("uploads"):
			w.Write([]byte(`<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>m</Key><UploadId>u1</UploadId></InitiateMultipartUploadResult>`))
		default:
			w.Header().Set("Content-Length", "5")
			w.Header().Set("ETag", `"e"`)
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
		}
	}))
	defer srv.Close()
	ca := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}))
	raw, _ := json.Marshal(map[string]any{"bucket": "b", "endpoint": srv.URL, "forcePathStyle": true, "caBundle": ca, "region": "us-east-1"})
	d := S3()
	cfg, err := d.ParseConfig(raw)
	if err != nil {
		t.Fatal(err)
	}
	st, err := d.Open(context.Background(), storage.Target{Config: cfg,
		Secret: credmodel.AWSAccessKey{AccessKeyID: "AKIA", SecretAccessKey: "s"}})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	w, err := st.NewWriter(context.Background(), "k", storage.WriteOptions{Size: 5})
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(w, strings.NewReader("hello"))
	if _, err := w.Commit(); err != nil {
		t.Fatalf("put: %v", err)
	}
	mw, err := st.(storage.MultipartWriter).NewMultipartWriter(context.Background(), "m", storage.WriteOptions{Size: 5})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := mw.WritePart(context.Background(), 1, strings.NewReader("hello"), 5); err != nil {
		t.Fatalf("part: %v", err)
	}
	mw.Abort()
	want := []put{{crc32c: "mnG7TA=="}, {crc32c: "mnG7TA=="}}
	if !reflect.DeepEqual(puts, want) {
		t.Errorf("puts = %+v, want %+v", puts, want)
	}
}

// A part waits for buffer budget before reading its body, so parallel parts cannot exhaust memory.
func TestS3PartsWaitForBufferBudget(t *testing.T) {
	srv := fakeMultipartS3(t)
	d := S3With(S3Options{WriteBudget: 8})
	cfg, _ := d.ParseConfig(json.RawMessage(`{"bucket":"b","endpoint":"` + srv.URL + `","forcePathStyle":true}`))
	st, err := d.Open(context.Background(), storage.Target{Config: cfg,
		Secret: credmodel.AWSAccessKey{AccessKeyID: "AKIA", SecretAccessKey: "s"}})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	w, err := st.(storage.MultipartWriter).NewMultipartWriter(context.Background(), "k", storage.WriteOptions{Size: 10})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	defer w.Abort()
	if err := d.budget.sem.Acquire(context.Background(), 4); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	body := strings.NewReader("0123456789")
	if err := w.WritePart(ctx, 1, body, 10); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("part over the free budget = %v, want it to wait", err)
	}
	if body.Len() != 10 {
		t.Errorf("a waiting part read %d bytes of its body", 10-body.Len())
	}
	d.budget.sem.Release(4)
	if err := w.WritePart(context.Background(), 1, body, 10); err != nil {
		t.Errorf("part once the budget is free: %v", err)
	}
}

// A stream takes budget a part at a time as data arrives, and gives it all back when it ends.
func TestS3StreamsTakeBudgetAsDataArrives(t *testing.T) {
	const total = 32 << 20
	f := &fakeS3{driver: S3With(S3Options{WriteBudget: total})}
	st := f.open(t)
	budget := f.driver.budget
	held, err := budget.take(context.Background(), total-5)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := st.NewWriter(ctx, "k", storage.WriteOptions{Size: 10}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stream over the free budget = %v, want it to wait before the source opens", err)
	}
	held()
	w, err := st.NewWriter(context.Background(), "k", storage.WriteOptions{Size: 10})
	if err != nil {
		t.Fatal(err)
	}
	if budget.sem.TryAcquire(total - 9) {
		t.Fatal("a 10-byte stream holds less than its size")
	}
	if !budget.sem.TryAcquire(total - 10) {
		t.Fatal("a 10-byte stream holds more than its size")
	}
	budget.sem.Release(total - 10)
	io.Copy(w, strings.NewReader("0123456789"))
	if _, err := w.Commit(); err != nil {
		t.Fatal(err)
	}
	if !budget.sem.TryAcquire(total) {
		t.Fatal("a committed stream kept its budget")
	}
	budget.sem.Release(total)

	w, _ = st.NewWriter(context.Background(), "k", storage.WriteOptions{Size: -1})
	if !budget.sem.TryAcquire(total - s3Limits.MinPartSize) {
		t.Error("a stream of unknown size holds more than one part before data arrives")
	} else {
		budget.sem.Release(total - s3Limits.MinPartSize)
	}
	w.Write(make([]byte, s3Limits.MinPartSize+1))
	if budget.sem.TryAcquire(total - 2*s3Limits.MinPartSize + 1) {
		t.Error("a stream past its first part holds no budget for the second")
	}
	w.Abort()
	if !budget.sem.TryAcquire(total) {
		t.Error("an aborted stream kept its budget")
	}
	budget.sem.Release(total)
}

// A part larger than any relay of an object S3 accepts is refused before it is buffered.
func TestS3PartsLargerThanARelayNeedsAreRefused(t *testing.T) {
	st := (&fakeS3{}).open(t)
	maxPart := st.(*s3Signer).maxPart()
	if want, _, _ := transfer.PartSize(s3Limits.MaxObjectSize, s3Limits); maxPart != want || want > maxPartSize {
		t.Fatalf("maxPart = %d, want %d", maxPart, want)
	}
	w, err := st.(storage.MultipartWriter).NewMultipartWriter(context.Background(), "k", storage.WriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Abort()
	if err := w.WritePart(context.Background(), 1, strings.NewReader(""), maxPart+1); !errors.Is(err, storage.ErrInvalid) {
		t.Errorf("oversized part = %v, want ErrInvalid", err)
	}
}

func TestS3AnonymousSignGet(t *testing.T) {
	cases := []struct {
		name string
		cfg  string
		path string
		want string
	}{
		{
			name: "path-style endpoint",
			cfg:  `{"bucket":"qa-public","region":"us-east-1","endpoint":"http://localhost:17070","forcePathStyle":true}`,
			path: "hello.txt",
			want: "http://localhost:17070/qa-public/hello.txt",
		},
		{
			name: "virtual-hosted AWS with prefix and spaces",
			cfg:  `{"bucket":"my-bucket","region":"us-west-2","prefix":"sub/dir"}`,
			path: "a/my file?.txt",
			want: "https://my-bucket.s3.us-west-2.amazonaws.com/sub/dir/a/my%20file%3F.txt",
		},
		{
			name: "plus sign and dotted bucket over https",
			cfg:  `{"bucket":"data.example.org","region":"eu-west-1"}`,
			path: "c++/a+b.txt",
			want: "https://s3.eu-west-1.amazonaws.com/data.example.org/c%2B%2B/a%2Bb.txt",
		},
	}
	d := S3()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := d.ParseConfig([]byte(tc.cfg))
			if err != nil {
				t.Fatal(err)
			}
			st, err := d.Open(context.Background(), storage.Target{Config: cfg})
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			if _, ok := st.(storage.UploadPlanner); ok {
				t.Fatalf("anonymous store should not implement UploadPlanner")
			}
			req, err := st.(storage.Signer).SignGet(context.Background(), tc.path, time.Minute)
			if err != nil {
				t.Fatalf("SignGet: %v", err)
			}
			if req.Method != http.MethodGet || req.URL != tc.want || len(req.Headers) != 0 {
				t.Fatalf("got %+v, want GET %s with no headers", req, tc.want)
			}
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type timeoutErr struct{}

func (*timeoutErr) Error() string   { return "i/o timeout" }
func (*timeoutErr) Timeout() bool   { return true }
func (*timeoutErr) Temporary() bool { return true }

// An endpoint no retry can fix fails for good: an untrusted certificate is an
// authentication failure, an unknown host invalid settings. A timeout stays transient.
func TestS3UnreachableEndpointsAreClassified(t *testing.T) {
	tlsSrv := httptest.NewTLSServer(&recorder{})
	t.Cleanup(tlsSrv.Close)
	d := S3()
	cfg, _ := d.ParseConfig(json.RawMessage(`{"bucket":"b","endpoint":"` + tlsSrv.URL + `","forcePathStyle":true}`))
	st, err := d.Open(context.Background(), storage.Target{Config: cfg})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var why storage.Reason
	if _, err := st.Stat(context.Background(), "obj"); !errors.Is(err, storage.ErrAuth) || !errors.As(err, &why) || !strings.Contains(string(why), "TLS certificate is not trusted") {
		t.Errorf("untrusted certificate: %v, want ErrAuth with a reason saying so", err)
	}

	for _, tc := range []struct {
		name string
		err  error
		want error
	}{
		{"unknown host", &net.DNSError{Err: "no such host", Name: "s3.example.invalid", IsNotFound: true}, storage.ErrInvalid},
		{"unknown host", &net.DNSError{Err: "no such host", Name: "s3.example.invalid", IsNotFound: true}, storage.Reason("the endpoint's host name does not resolve")},
		{"resolver timeout", &net.DNSError{Err: "i/o timeout", Name: "s3.example.org", IsTimeout: true}, storage.ErrTransient},
		{"dial timeout", &timeoutErr{}, storage.ErrTransient},
	} {
		d := &S3Driver{transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: tc.err}
		})}
		cfg, _ := d.ParseConfig(json.RawMessage(`{"bucket":"b","endpoint":"http://s3.example.org","forcePathStyle":true}`))
		st, err := d.Open(context.Background(), storage.Target{Config: cfg})
		if err != nil {
			t.Fatal(err)
		}
		_, err = st.Stat(context.Background(), "obj")
		var reason storage.Reason
		if r, ok := tc.want.(storage.Reason); ok {
			if !errors.As(err, &reason) || reason != r {
				t.Errorf("%s: %v, want the reason %q", tc.name, err, r)
			}
		} else if !errors.Is(err, tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, err, tc.want)
		}
		st.Close()
	}
}
