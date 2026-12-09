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

package storage

import (
	"context"
	"net/http"
	"time"
)

// SignedRequest is a bearer capability for one HTTP request. Never log or store it.
type SignedRequest struct {
	URL       string      `json:"url"`
	Method    string      `json:"method"`
	Headers   http.Header `json:"headers,omitempty"`
	ExpiresAt time.Time   `json:"expiresAt"`
}

// Signer is implemented by stores whose credential can sign a read URL.
type Signer interface {
	SignGet(ctx context.Context, p string, ttl time.Duration) (SignedRequest, error)
}

// UploadPlanKind is how a remote client uploads one object.
type UploadPlanKind string

const (
	UploadSinglePut    UploadPlanKind = "SINGLE_PUT"
	UploadS3Multipart  UploadPlanKind = "S3_MULTIPART"
	UploadGCSResumable UploadPlanKind = "GCS_RESUMABLE"
	UploadAzureBlocks  UploadPlanKind = "AZURE_BLOCKS"
	UploadRelay        UploadPlanKind = "RELAY"
)

// UploadRef identifies an upload in progress (an S3 upload id, a GCS session URI).
type UploadRef struct {
	Path     string `json:"path"`
	UploadID string `json:"uploadId"`
}

// UploadPlan tells a remote client how to upload one object of a known size.
type UploadPlan struct {
	Kind UploadPlanKind `json:"kind"`
	// Put is the signed request for SINGLE_PUT, or the session URI for GCS_RESUMABLE.
	Put *SignedRequest `json:"put,omitempty"`
	// Ref and PartSize describe a part upload (S3_MULTIPART, AZURE_BLOCKS).
	Ref       *UploadRef `json:"ref,omitempty"`
	PartSize  int64      `json:"partSize,omitempty"`
	PartCount int        `json:"partCount,omitempty"`
}

// PartSpec is one part a client is about to upload.
type PartSpec struct {
	Number    int       `json:"number"`
	Size      int64     `json:"size"`
	Checksums Checksums `json:"checksums,omitempty"`
}

// CompletedPart is one uploaded part as the provider acknowledged it.
type CompletedPart struct {
	Number    int       `json:"number"`
	ETag      string    `json:"etag"`
	Checksums Checksums `json:"checksums,omitempty"`
}

// UploadPlanner is implemented by stores whose credential can sign uploads.
type UploadPlanner interface {
	// PlanUpload returns how a remote client uploads one object of a known size. sums
	// may be empty: a large object is hashed while it is uploaded, not before.
	PlanUpload(ctx context.Context, p string, size int64, sums Checksums, ttl time.Duration) (UploadPlan, error)
	// SignParts signs each part for its own size and checksum.
	SignParts(ctx context.Context, ref UploadRef, parts []PartSpec, ttl time.Duration) ([]SignedRequest, error)
	// CompleteUpload assembles the parts; whole carries the client's full-object checksums.
	CompleteUpload(ctx context.Context, ref UploadRef, parts []CompletedPart, whole Checksums) (ObjectInfo, error)
	AbortUpload(ctx context.Context, ref UploadRef) error
}
