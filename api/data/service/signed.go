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
	"context"
	"net/url"
	"time"

	"github.com/apache/airavata/internal/httpx"
	"github.com/apache/airavata/internal/storage"

	dto "github.com/apache/airavata/api/data/dto"
	model "github.com/apache/airavata/api/data/model"
	sharingmodel "github.com/apache/airavata/api/sharing/model"
)

// signedURLTTL is short because a signed request is a bearer capability.
const signedURLTTL = 15 * time.Minute

// maxVerifyHashBytes bounds the in-place hash a verify request may run on an SSH host.
const maxVerifyHashBytes = 1 << 30

// productStore is an opened file product checked for perm, with its path.
type productStore struct {
	product *model.DataProduct
	held    sharingmodel.AccessPermission
	store   storage.Store
	path    string
}

func (s *DataTransferService) openChecked(ctx context.Context, id string, perm sharingmodel.AccessPermission) (*productStore, error) {
	product, err := s.requireProduct(ctx, id)
	if err != nil {
		return nil, err
	}
	held, _, err := s.require(ctx, product, perm)
	if err != nil {
		return nil, err
	}
	st, p, err := s.openFile(ctx, product)
	if err != nil {
		return nil, err
	}
	return &productStore{product: product, held: held, store: st, path: p}, nil
}

func productURL(id, suffix string) string {
	return "/api/v1/data-products/" + url.PathEscape(id) + suffix
}

// DownloadURL signs a GET of the product's content, under the same check as /content.
func (s *DataTransferService) DownloadURL(ctx context.Context, id string) (*dto.SignedRequestResponse, error) {
	ps, err := s.openChecked(ctx, id, sharingmodel.AccessPermissionRead)
	if err != nil {
		return nil, err
	}
	defer ps.store.Close()
	signer, ok := ps.store.(storage.Signer)
	if !ok {
		return nil, httpx.Conflict("The storage of data product %s cannot sign URLs: download through %s",
			ps.product.ID, productURL(ps.product.ID, "/content"))
	}
	if _, err := ps.store.Stat(ctx, ps.path); err != nil {
		return nil, StorageError(err, "Could not find data product %s", ps.product.ID)
	}
	req, err := signer.SignGet(ctx, ps.path, signedURLTTL)
	if err != nil {
		return nil, StorageError(err, "Could not sign a download of data product %s", ps.product.ID)
	}
	out := dto.ToSignedRequestResponse(req)
	return &out, nil
}

// UploadURL plans an upload, answering RELAY when the storage cannot sign.
func (s *DataTransferService) UploadURL(ctx context.Context, id string, req *dto.UploadURLRequest) (*dto.UploadPlanResponse, error) {
	ps, err := s.openChecked(ctx, id, sharingmodel.AccessPermissionWrite)
	if err != nil {
		return nil, err
	}
	defer ps.store.Close()
	if err := s.requireContentWritable(ctx, ps.product); err != nil {
		return nil, err
	}
	planner, ok := ps.store.(storage.UploadPlanner)
	if !ok {
		return &dto.UploadPlanResponse{Kind: storage.UploadRelay, ContentURL: productURL(ps.product.ID, "/content")}, nil
	}
	plan, err := planner.PlanUpload(ctx, ps.path, *req.Size, req.Checksums(), signedURLTTL)
	if err != nil {
		return nil, StorageError(err, "Could not plan an upload of data product %s", ps.product.ID)
	}
	out := &dto.UploadPlanResponse{Kind: plan.Kind, PartSize: plan.PartSize, PartCount: plan.PartCount}
	switch plan.Kind {
	case storage.UploadSinglePut:
		put := dto.ToSignedRequestResponse(*plan.Put)
		out.Put, out.VerifyURL = &put, productURL(ps.product.ID, "/verify")
	case storage.UploadS3Multipart:
		base := productURL(ps.product.ID, "/upload-url/"+url.PathEscape(plan.Ref.UploadID))
		out.UploadID, out.PartsURL, out.CompleteURL = plan.Ref.UploadID, base+"/parts", base+"/complete"
	default:
		out.ContentURL = productURL(ps.product.ID, "/content")
	}
	return out, nil
}

func (s *DataTransferService) openPlanner(ctx context.Context, id string) (*productStore, storage.UploadPlanner, error) {
	ps, err := s.openChecked(ctx, id, sharingmodel.AccessPermissionWrite)
	if err != nil {
		return nil, nil, err
	}
	if err := s.requireContentWritable(ctx, ps.product); err != nil {
		ps.store.Close()
		return nil, nil, err
	}
	planner, ok := ps.store.(storage.UploadPlanner)
	if !ok {
		ps.store.Close()
		return nil, nil, httpx.Conflict("The storage of data product %s cannot take part uploads", ps.product.ID)
	}
	return ps, planner, nil
}

// SignUploadParts signs requests for parts of a multipart upload of the product.
func (s *DataTransferService) SignUploadParts(ctx context.Context, id, uploadID string, req *dto.UploadPartsRequest) (*dto.UploadPartsResponse, error) {
	ps, planner, err := s.openPlanner(ctx, id)
	if err != nil {
		return nil, err
	}
	defer ps.store.Close()
	signed, err := planner.SignParts(ctx, storage.UploadRef{Path: ps.path, UploadID: uploadID}, req.Specs(), signedURLTTL)
	if err != nil {
		return nil, StorageError(err, "Could not sign parts of data product %s", ps.product.ID)
	}
	out := &dto.UploadPartsResponse{Parts: make([]dto.SignedPartResponse, len(signed))}
	for i, r := range signed {
		out.Parts[i] = dto.SignedPartResponse{Number: req.Parts[i].Number, SignedRequestResponse: dto.ToSignedRequestResponse(r)}
	}
	return out, nil
}

// CompleteUpload assembles a multipart upload and records what the storage verified.
func (s *DataTransferService) CompleteUpload(ctx context.Context, id, uploadID string, req *dto.CompleteUploadRequest) (*dto.DataProductResponse, error) {
	ps, planner, err := s.openPlanner(ctx, id)
	if err != nil {
		return nil, err
	}
	defer ps.store.Close()
	parts, whole := req.Completed()
	info, err := planner.CompleteUpload(ctx, storage.UploadRef{Path: ps.path, UploadID: uploadID}, parts, whole)
	if err != nil {
		return nil, StorageError(err, "Could not complete the upload of data product %s", ps.product.ID)
	}
	return s.record(ctx, ps, info)
}

// AbortUpload discards a multipart upload of the product.
func (s *DataTransferService) AbortUpload(ctx context.Context, id, uploadID string) error {
	ps, planner, err := s.openPlanner(ctx, id)
	if err != nil {
		return err
	}
	defer ps.store.Close()
	if err := planner.AbortUpload(ctx, storage.UploadRef{Path: ps.path, UploadID: uploadID}); err != nil {
		return StorageError(err, "Could not abort the upload of data product %s", ps.product.ID)
	}
	return nil
}

// Verify records what the storage holds; an unprovable checksum is cleared.
func (s *DataTransferService) Verify(ctx context.Context, id string) (*dto.DataProductResponse, error) {
	ps, err := s.openChecked(ctx, id, sharingmodel.AccessPermissionWrite)
	if err != nil {
		return nil, err
	}
	defer ps.store.Close()
	info, err := ps.store.Stat(ctx, ps.path)
	if err != nil {
		return nil, StorageError(err, "Could not verify data product %s", ps.product.ID)
	}
	if info.Checksums[storage.SHA256] == "" && info.Size <= maxVerifyHashBytes {
		if h, ok := ps.store.(storage.Hasher); ok {
			sum, err := h.Hash(ctx, ps.path, storage.SHA256)
			if err != nil {
				return nil, StorageError(err, "Could not hash data product %s", ps.product.ID)
			}
			if info.Checksums == nil {
				info.Checksums = storage.Checksums{}
			}
			info.Checksums[storage.SHA256] = sum
		}
	}
	return s.record(ctx, ps, info)
}

func (s *DataTransferService) record(ctx context.Context, ps *productStore, info storage.ObjectInfo) (*dto.DataProductResponse, error) {
	provisioned := model.ProvisionStatusProvisioned
	now := time.Now().UnixMilli()
	size := info.Size
	p := ps.product
	p.ProvisionStatus, p.SizeBytes, p.VerifiedAt = &provisioned, &size, &now
	p.Checksum = optional(checksumOf(info.Checksums))
	p.VersionID = optional(info.VersionID)
	if err := s.recordVerified(ctx, p); err != nil {
		return nil, err
	}
	out := dto.ToDataProductResponseWith(p, string(ps.held))
	return &out, nil
}

// checksumOf renders the strongest whole-object checksum as "algo:value".
func checksumOf(sums storage.Checksums) string {
	for _, algo := range []storage.Algo{storage.SHA256, storage.CRC32C} {
		if v := sums[algo]; v != "" {
			return string(algo) + ":" + v
		}
	}
	return ""
}
