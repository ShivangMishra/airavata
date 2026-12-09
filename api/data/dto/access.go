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

package dto

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/apache/airavata/internal/httpx"
	"github.com/apache/airavata/internal/storage"
)

// MaxPartsPerRequest bounds how many parts one request signs or completes.
const MaxPartsPerRequest = 10000

// SignedRequestResponse is a bearer capability until ExpiresAt: never log it.
type SignedRequestResponse struct {
	URL       string            `json:"url"`
	Method    string            `json:"method"`
	Headers   map[string]string `json:"headers,omitempty"`
	ExpiresAt int64             `json:"expiresAt"`
}

// ToSignedRequestResponse flattens a signed request's headers to one value each.
func ToSignedRequestResponse(r storage.SignedRequest) SignedRequestResponse {
	out := SignedRequestResponse{URL: r.URL, Method: r.Method, ExpiresAt: r.ExpiresAt.UnixMilli()}
	if len(r.Headers) > 0 {
		out.Headers = make(map[string]string, len(r.Headers))
		for name, values := range r.Headers {
			out.Headers[name] = strings.Join(values, ",")
		}
	}
	return out
}

// UploadURLRequest asks how to upload a product's content of a known size.
type UploadURLRequest struct {
	Size *int64 `json:"size"`
	// SHA256 is the content's lowercase hex SHA-256, signed into a single PUT when given.
	SHA256 string `json:"sha256,omitempty"`
}

// Validate implements httpx.Validator.
func (r *UploadURLRequest) Validate() []httpx.FieldError {
	var c httpx.Constraints
	if r.Size == nil || *r.Size < 0 {
		c.Add("size", "size is required and must not be negative")
	}
	if r.SHA256 != "" && !isHex(r.SHA256, 64) {
		c.Add("sha256", "sha256 must be 64 lowercase hex digits")
	}
	return c.Fields()
}

// Checksums returns the declared checksums.
func (r *UploadURLRequest) Checksums() storage.Checksums {
	if r.SHA256 == "" {
		return nil
	}
	return storage.Checksums{storage.SHA256: r.SHA256}
}

// UploadPlanResponse tells a client how to upload one product's content (docs/api.md).
type UploadPlanResponse struct {
	Kind        storage.UploadPlanKind `json:"kind"`
	Put         *SignedRequestResponse `json:"put,omitempty"`
	UploadID    string                 `json:"uploadId,omitempty"`
	PartSize    int64                  `json:"partSize,omitempty"`
	PartCount   int                    `json:"partCount,omitempty"`
	PartsURL    string                 `json:"partsUrl,omitempty"`
	CompleteURL string                 `json:"completeUrl,omitempty"`
	VerifyURL   string                 `json:"verifyUrl,omitempty"`
	ContentURL  string                 `json:"contentUrl,omitempty"`
}

// UploadPartRequest is one part a client is about to upload.
type UploadPartRequest struct {
	Number int    `json:"number"`
	Size   int64  `json:"size"`
	CRC32C string `json:"crc32c"`
}

// UploadPartsRequest asks for signed requests for some parts of a multipart upload.
type UploadPartsRequest struct {
	Parts []UploadPartRequest `json:"parts"`
}

// Validate implements httpx.Validator.
func (r *UploadPartsRequest) Validate() []httpx.FieldError {
	var c httpx.Constraints
	if len(r.Parts) == 0 || len(r.Parts) > MaxPartsPerRequest {
		c.Add("parts", fmt.Sprintf("between 1 and %d parts are required", MaxPartsPerRequest))
	}
	return c.Fields()
}

// Specs converts the request to the storage SPI's part specs.
func (r *UploadPartsRequest) Specs() []storage.PartSpec {
	out := make([]storage.PartSpec, len(r.Parts))
	for i, p := range r.Parts {
		out[i] = storage.PartSpec{Number: p.Number, Size: p.Size, Checksums: storage.Checksums{storage.CRC32C: p.CRC32C}}
	}
	return out
}

// UploadPartsResponse holds one signed request per part, in request order.
type UploadPartsResponse struct {
	Parts []SignedPartResponse `json:"parts"`
}

// SignedPartResponse is the signed request for one part.
type SignedPartResponse struct {
	Number int `json:"number"`
	SignedRequestResponse
}

// CompletedPartRequest is one uploaded part as the storage acknowledged it.
type CompletedPartRequest struct {
	Number int    `json:"number"`
	ETag   string `json:"etag"`
	CRC32C string `json:"crc32c,omitempty"`
}

// CompleteUploadRequest assembles a multipart upload; CRC32C is the whole object's.
type CompleteUploadRequest struct {
	Parts  []CompletedPartRequest `json:"parts"`
	CRC32C string                 `json:"crc32c,omitempty"`
}

// Validate implements httpx.Validator.
func (r *CompleteUploadRequest) Validate() []httpx.FieldError {
	var c httpx.Constraints
	if len(r.Parts) == 0 || len(r.Parts) > MaxPartsPerRequest {
		c.Add("parts", fmt.Sprintf("between 1 and %d parts are required", MaxPartsPerRequest))
	}
	return c.Fields()
}

// Completed converts the request to the storage SPI's parts and whole-object checksums.
func (r *CompleteUploadRequest) Completed() ([]storage.CompletedPart, storage.Checksums) {
	parts := make([]storage.CompletedPart, len(r.Parts))
	for i, p := range r.Parts {
		parts[i] = storage.CompletedPart{Number: p.Number, ETag: p.ETag}
		if p.CRC32C != "" {
			parts[i].Checksums = storage.Checksums{storage.CRC32C: p.CRC32C}
		}
	}
	var whole storage.Checksums
	if r.CRC32C != "" {
		whole = storage.Checksums{storage.CRC32C: r.CRC32C}
	}
	return parts, whole
}

// StorageKindResponse is a storage kind this server supports.
type StorageKindResponse struct {
	Kind string `json:"kind"`
	// CredentialKinds are the generic credentials it takes; empty means an SSH credential.
	CredentialKinds []string        `json:"credentialKinds"`
	UsesSSHKey      bool            `json:"usesSshCredential"`
	ConfigSchema    json.RawMessage `json:"configSchema"`
}

// StorageVerifyResponse reports whether a storage could be read and what it can sign.
type StorageVerifyResponse struct {
	OK          bool                `json:"ok"`
	Error       *StorageVerifyError `json:"error,omitempty"`
	SignedReads bool                `json:"signedReads"`
	UploadPlans bool                `json:"uploadPlans"`
}

// StorageVerifyError is a classified storage failure.
type StorageVerifyError struct {
	Class   string `json:"class"`
	Message string `json:"message"`
}

// StorageObjectResponse is one object in a storage listing.
type StorageObjectResponse struct {
	Path     string `json:"path"`
	Size     int64  `json:"size"`
	Modified int64  `json:"modified,omitempty"`
}

// StorageObjectsResponse is one level of a storage listing.
type StorageObjectsResponse struct {
	Objects       []StorageObjectResponse `json:"objects"`
	Prefixes      []string                `json:"prefixes"`
	NextPageToken string                  `json:"nextPageToken,omitempty"`
}

// ToStorageObjectsResponse converts one listing page.
func ToStorageObjectsResponse(page storage.BrowsePage) StorageObjectsResponse {
	out := StorageObjectsResponse{
		Objects:       make([]StorageObjectResponse, 0, len(page.Objects)),
		Prefixes:      page.Prefixes,
		NextPageToken: page.NextPageToken,
	}
	if out.Prefixes == nil {
		out.Prefixes = []string{}
	}
	for _, o := range page.Objects {
		obj := StorageObjectResponse{Path: o.Path, Size: o.Size}
		if !o.ModTime.IsZero() {
			obj.Modified = o.ModTime.UnixMilli()
		}
		out.Objects = append(out.Objects, obj)
	}
	return out
}

func isHex(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
