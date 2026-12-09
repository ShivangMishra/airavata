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
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	credmodel "github.com/apache/airavata/api/credentials/model"
	"github.com/apache/airavata/internal/storage"
)

// S3Config is an S3 storage's non-secret settings. It never holds a secret.
type S3Config struct {
	Bucket string `json:"bucket"`
	// Region defaults to us-east-1 when an endpoint is given (most S3-compatible servers ignore it).
	Region         string `json:"region,omitempty"`
	Prefix         string `json:"prefix,omitempty"`
	Endpoint       string `json:"endpoint,omitempty"`
	ForcePathStyle bool   `json:"forcePathStyle,omitempty"`
	// CABundle is PEM certificates trusted in addition to the system roots.
	CABundle      string `json:"caBundle,omitempty"`
	SSE           *SSE   `json:"sse,omitempty"`
	RequesterPays bool   `json:"requesterPays,omitempty"`
}

// SSE selects server-side encryption for writes.
type SSE struct {
	Mode     string `json:"mode"`
	KMSKeyID string `json:"kmsKeyId,omitempty"`
}

// S3Driver opens S3 and S3-compatible buckets.
type S3Driver struct {
	// transport, when set, replaces the HTTP transport (tests only).
	transport http.RoundTripper
	budget    *byteBudget
	limits    storage.PartLimits
	// concurrency is how many parts one stream sends at once.
	concurrency int
}

// S3Options tune the driver's uploads, as the AWS CLI's multipart settings do; a zero field keeps its default.
type S3Options struct {
	// WriteBudget is the memory all writes may buffer at once (512 MiB).
	WriteBudget int64
	// MultipartThreshold is the size from which an upload goes up in parts (64 MiB).
	MultipartThreshold int64
	// PartSize is each part's size, raised when an object would need more than 10,000 parts (8 MiB).
	PartSize int64
	// PartConcurrency is how many parts one stream sends at once (5).
	PartConcurrency int
}

// S3 returns the S3 driver with default options.
func S3() *S3Driver { return S3With(S3Options{}) }

// S3With returns the S3 driver with the given options.
func S3With(o S3Options) *S3Driver {
	d := &S3Driver{budget: newByteBudget(cmp.Or(o.WriteBudget, defaultWriteBudget)), limits: s3Limits,
		concurrency: cmp.Or(o.PartConcurrency, defaultPartConcurrency)}
	d.limits.Threshold = cmp.Or(o.MultipartThreshold, d.limits.Threshold)
	d.limits.MinPartSize = cmp.Or(o.PartSize, d.limits.MinPartSize)
	return d
}

func (d *S3Driver) Kind() storage.Kind { return storage.KindS3 }

func (d *S3Driver) CredentialKinds() []credmodel.Kind {
	return []credmodel.Kind{credmodel.KindAWSAccessKey}
}

func (d *S3Driver) PathRules() storage.PathRules { return pathRules }

func (d *S3Driver) URI(cfg storage.Config, p string) string {
	c, _ := cfg.(S3Config)
	return "s3://" + c.Bucket + "/" + c.Prefix + p
}

// ConfigSchema describes S3Config.
func (d *S3Driver) ConfigSchema() json.RawMessage { return s3ConfigSchema }

var s3ConfigSchema = json.RawMessage(`{
  "type": "object",
  "additionalProperties": false,
  "required": ["bucket"],
  "properties": {
    "bucket": {"type": "string", "minLength": 1, "pattern": "^[^/ ]+$"},
    "region": {"type": "string", "description": "Required unless endpoint is set; then defaults to us-east-1"},
    "prefix": {"type": "string", "description": "Key prefix every path is confined to"},
    "endpoint": {"type": "string", "format": "uri", "description": "S3-compatible server, http(s)://host[:port]"},
    "forcePathStyle": {"type": "boolean"},
    "caBundle": {"type": "string", "description": "PEM certificates trusted in addition to the system roots"},
    "sse": {
      "type": "object",
      "additionalProperties": false,
      "required": ["mode"],
      "properties": {
        "mode": {"enum": ["AES256", "aws:kms", "aws:kms:dsse"]},
        "kmsKeyId": {"type": "string"}
      }
    },
    "requesterPays": {"type": "boolean"}
  }
}`)

// ParseConfig strictly decodes, validates and normalises an S3Config.
func (d *S3Driver) ParseConfig(raw json.RawMessage) (storage.Config, error) {
	var c S3Config
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, err
	}
	c.Bucket = strings.TrimSpace(c.Bucket)
	c.Region = strings.TrimSpace(c.Region)
	c.Endpoint = strings.TrimRight(strings.TrimSpace(c.Endpoint), "/")
	if c.Bucket == "" || strings.ContainsAny(c.Bucket, "/ ") {
		return nil, errors.New("bucket is required and may not contain '/' or spaces")
	}
	if c.Endpoint != "" {
		u, err := url.Parse(c.Endpoint)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" ||
			u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
			return nil, errors.New("endpoint must be an http(s) URL with a host and nothing else")
		}
		if c.Region == "" {
			c.Region = "us-east-1"
		}
	}
	if c.Region == "" {
		return nil, errors.New("region is required")
	}
	if c.Prefix != "" {
		c.Prefix = strings.TrimSuffix(c.Prefix, "/") + "/"
		if _, err := storage.CleanPath(c.Prefix, pathRules); err != nil {
			return nil, fmt.Errorf("prefix: %v", err)
		}
	}
	if c.CABundle != "" {
		if !x509.NewCertPool().AppendCertsFromPEM([]byte(c.CABundle)) {
			return nil, errors.New("caBundle holds no PEM certificate")
		}
	}
	if c.SSE != nil {
		switch types.ServerSideEncryption(c.SSE.Mode) {
		case types.ServerSideEncryptionAes256:
			if c.SSE.KMSKeyID != "" {
				return nil, errors.New("sse: kmsKeyId applies to aws:kms only")
			}
		case types.ServerSideEncryptionAwsKms, types.ServerSideEncryptionAwsKmsDsse:
		default:
			return nil, fmt.Errorf("sse: mode must be AES256, aws:kms or aws:kms:dsse")
		}
	}
	return c, nil
}

// Open builds an S3 client from the target alone: its config, its credential (or none
// when anonymous) and an HTTP client of its own. Nothing is read from the environment,
// shared config files or instance metadata.
func (d *S3Driver) Open(ctx context.Context, t storage.Target) (storage.Store, error) {
	c, ok := t.Config.(S3Config)
	if !ok {
		return nil, fmt.Errorf("objectstore: config is %T, not S3Config", t.Config)
	}
	client, release, err := d.client(c, t)
	if err != nil {
		return nil, err
	}
	defaults := S3()
	budget, limits, concurrency := d.budget, d.limits, d.concurrency
	if budget == nil {
		budget, limits, concurrency = defaults.budget, defaults.limits, defaults.concurrency
	}
	st := &Store{client: client, bucketName: c.Bucket, prefix: c.Prefix, sse: c.SSE, requesterPays: c.RequesterPays,
		limits: limits, budget: budget, concurrency: concurrency, closer: release}
	if t.Secret == nil {
		return &s3ReadSigner{Store: st, endpoint: c.Endpoint, region: c.Region, forcePathStyle: c.ForcePathStyle}, nil
	}
	return &s3Signer{st}, nil
}

// client returns the S3 client and a release that closes its idle connections.
func (d *S3Driver) client(c S3Config, t storage.Target) (*s3.Client, func(), error) {
	var creds aws.CredentialsProvider
	switch secret := t.Secret.(type) {
	case nil:
		creds = aws.AnonymousCredentials{}
	case credmodel.AWSAccessKey:
		creds = credentials.NewStaticCredentialsProvider(secret.AccessKeyID, secret.SecretAccessKey, secret.SessionToken)
	default:
		return nil, nil, fmt.Errorf("objectstore: S3 cannot authenticate with %T", t.Secret)
	}
	httpClient, release := t.HTTP, func() {}
	if httpClient == nil {
		var err error
		if httpClient, err = d.httpClient(c.CABundle); err != nil {
			return nil, nil, err
		}
		if tr, ok := httpClient.Transport.(*http.Transport); ok && tr != d.transport {
			release = tr.CloseIdleConnections
		}
	}
	cfg := aws.Config{
		Region:      c.Region,
		Credentials: creds,
		HTTPClient:  httpClient,
	}
	// S3-compatible servers vary in checksum support; send and verify them only where required.
	if c.Endpoint != "" {
		cfg.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		cfg.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	}
	return s3.NewFromConfig(cfg, func(o *s3.Options) {
		if c.Endpoint != "" {
			o.BaseEndpoint = aws.String(c.Endpoint)
		}
		o.UsePathStyle = c.ForcePathStyle
		// Servers without aws-chunked trailer support still take a checksum header.
		if c.Endpoint != "" {
			o.APIOptions = append(o.APIOptions, headerChecksums)
		}
		if c.RequesterPays {
			o.APIOptions = append(o.APIOptions, smithyhttp.SetHeaderValue("x-amz-request-payer", "requester"))
		}
	}), release, nil
}

// httpClient verifies TLS against system roots plus caBundle, ignores env proxies and never follows redirects.
func (d *S3Driver) httpClient(caBundle string) (*http.Client, error) {
	roots, err := x509.SystemCertPool()
	if err != nil || roots == nil {
		roots = x509.NewCertPool()
	}
	if caBundle != "" && !roots.AppendCertsFromPEM([]byte(caBundle)) {
		return nil, errors.New("objectstore: caBundle holds no PEM certificate")
	}
	if d.transport != nil {
		return &http.Client{Transport: d.transport, CheckRedirect: noRedirects}, nil
	}
	return &http.Client{CheckRedirect: noRedirects, Transport: &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSClientConfig:       &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 2 * time.Minute,
		ExpectContinueTimeout: time.Second,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		ForceAttemptHTTP2:     true,
	}}, nil
}

// noRedirects stops a storage endpoint from bouncing signed requests to another host.
func noRedirects(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

func classifyS3(err error) error {
	var api smithy.APIError
	if errors.As(err, &api) {
		switch api.ErrorCode() {
		case "NoSuchKey", "NoSuchBucket", "NotFound", "NoSuchUpload":
			return storage.ErrNotFound
		case "AccessDenied", "Forbidden", "AllAccessDisabled", "AccountProblem":
			return storage.ErrPermission
		case "InvalidAccessKeyId", "SignatureDoesNotMatch", "ExpiredToken", "InvalidToken", "TokenRefreshRequired":
			return storage.ErrAuth
		case "InvalidRange", "InvalidArgument", "InvalidRequest", "EntityTooLarge", "EntityTooSmall",
			"InvalidPart", "InvalidPartOrder", "InvalidDigest", "ObjectParentIsFile", "ExistingObjectIsDirectory",
			"InvalidObjectState", "PermanentRedirect", "AuthorizationHeaderMalformed":
			return storage.ErrInvalid
		// Bytes damaged in flight, or a source changed since it was stat'ed: a retry starts afresh.
		case "BadDigest", "PreconditionFailed",
			"SlowDown", "ServiceUnavailable", "InternalError", "RequestTimeout", "Throttling", "ThrottlingException":
			return storage.ErrTransient
		case "NotImplemented":
			return storage.ErrUnsupported
		}
	}
	var resp *smithyhttp.ResponseError
	if errors.As(err, &resp) && resp.HTTPStatusCode() >= 500 {
		return storage.ErrTransient
	}
	// A host name that does not exist is the settings' fault, as the SDK's retryer also holds.
	var dns *net.DNSError
	if errors.As(err, &dns) && dns.IsNotFound {
		return storage.ErrInvalid
	}
	if untrusted(err) {
		return storage.ErrAuth
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return storage.ErrTransient
	}
	return nil
}

// reasonOf explains, in Airavata's own words, an endpoint failure the settings can fix.
func reasonOf(err error) storage.Reason {
	var dns *net.DNSError
	var api smithy.APIError
	if errors.As(err, &api) {
		switch api.ErrorCode() {
		case "InvalidObjectState":
			return "the object is archived (for example in Glacier); restore it before reading it"
		case "PermanentRedirect", "AuthorizationHeaderMalformed":
			return "the bucket is in another region; set the storage's region to the bucket's"
		}
	}
	switch {
	case errors.As(err, &dns) && dns.IsNotFound:
		return "the endpoint's host name does not resolve"
	case untrusted(err):
		return "the endpoint's TLS certificate is not trusted; add its CA to caBundle"
	}
	return ""
}

// untrusted reports a TLS certificate that failed verification: the server could not be authenticated.
func untrusted(err error) bool {
	var verify *tls.CertificateVerificationError
	var authority x509.UnknownAuthorityError
	var host x509.HostnameError
	var invalid x509.CertificateInvalidError
	return errors.As(err, &verify) || errors.As(err, &authority) || errors.As(err, &host) || errors.As(err, &invalid)
}
