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
	"errors"

	"github.com/apache/airavata/internal/auth"
	"github.com/apache/airavata/internal/httpx"
	"github.com/apache/airavata/internal/storage"

	dto "github.com/apache/airavata/api/data/dto"
	sharingmodel "github.com/apache/airavata/api/sharing/model"
)

// maxBrowsePageSize bounds one listing page.
const maxBrowsePageSize = 1000

// verifyProbe is a path no storage is expected to hold; finding it missing proves access.
const verifyProbe = ".airavata-verify-probe"

// RequireStagingUse checks the caller holds READ (or WRITE, to write) on a storage.
func (s *DataStorageService) RequireStagingUse(ctx context.Context, id string, write bool) error {
	if _, err := auth.RequireAuthenticated(ctx); err != nil {
		return err
	}
	st, err := s.requireStorage(ctx, id)
	if err != nil {
		return err
	}
	want := sharingmodel.AccessPermissionRead
	if write {
		want = sharingmodel.AccessPermissionWrite
	}
	_, err = s.require(ctx, st, want)
	return err
}

// Kinds lists the storage kinds this server supports and the config each takes.
func (s *DataStorageService) Kinds(ctx context.Context) ([]dto.StorageKindResponse, error) {
	if _, err := auth.RequireAuthenticated(ctx); err != nil {
		return nil, err
	}
	kinds := s.registry.Kinds()
	out := make([]dto.StorageKindResponse, 0, len(kinds))
	for _, kind := range kinds {
		d, err := s.registry.Driver(kind)
		if err != nil {
			return nil, err
		}
		creds := make([]string, 0, len(d.CredentialKinds()))
		for _, c := range d.CredentialKinds() {
			creds = append(creds, string(c))
		}
		out = append(out, dto.StorageKindResponse{
			Kind:            string(kind),
			CredentialKinds: creds,
			UsesSSHKey:      len(creds) == 0,
			ConfigSchema:    d.ConfigSchema(),
		})
	}
	return out, nil
}

// Verify opens the storage and reads from it, reporting a classified failure in the body.
func (s *DataStorageService) Verify(ctx context.Context, id string) (*dto.StorageVerifyResponse, error) {
	principal, err := auth.RequireAuthenticated(ctx)
	if err != nil {
		return nil, err
	}
	st, err := s.requireStorage(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, err := s.require(ctx, st, sharingmodel.AccessPermissionWrite); err != nil {
		return nil, err
	}
	opened, err := s.opener.open(ctx, st, principal.Name)
	if err != nil {
		return verifyFailure(err)
	}
	defer opened.Store.Close()
	if err := probe(ctx, opened.Store); err != nil {
		return verifyFailure(err)
	}
	_, signs := opened.Store.(storage.Signer)
	_, plans := opened.Store.(storage.UploadPlanner)
	return &dto.StorageVerifyResponse{OK: true, SignedReads: signs, UploadPlans: plans}, nil
}

// probe lists one entry where listing is cheap, otherwise stats a path expected to be missing.
func probe(ctx context.Context, st storage.Store) error {
	if b, ok := st.(storage.Browser); ok {
		_, err := b.Browse(ctx, "", storage.BrowseOptions{PageSize: 1})
		return err
	}
	if _, err := st.Stat(ctx, verifyProbe); err != nil && storage.Classify(err) != storage.ErrNotFound {
		return err
	}
	return nil
}

func verifyFailure(err error) (*dto.StorageVerifyResponse, error) {
	var httpErr *httpx.Error
	if errors.As(err, &httpErr) && storage.Classify(err) == nil {
		return &dto.StorageVerifyResponse{Error: &dto.StorageVerifyError{Class: "INVALID", Message: httpErr.Message}}, nil
	}
	class, message := "UNKNOWN", "the storage could not be reached"
	switch storage.Classify(err) {
	case storage.ErrNotFound:
		class, message = "NOT_FOUND", "the bucket or root path does not exist"
	case storage.ErrPermission:
		class, message = "PERMISSION", "the storage refused access"
	case storage.ErrAuth:
		class, message = "AUTH", "the storage rejected the credential"
	case storage.ErrUnsupported:
		class, message = "UNSUPPORTED", "the storage does not support this check"
	case storage.ErrInvalid:
		class, message = "INVALID", "the storage settings are invalid"
	case storage.ErrTransient:
		class, message = "TRANSIENT", "the storage is temporarily unavailable"
	}
	var reason storage.Reason
	if errors.As(err, &reason) {
		message = string(reason)
	}
	return &dto.StorageVerifyResponse{Error: &dto.StorageVerifyError{Class: class, Message: message}}, nil
}

// Browse lists one level of a storage under prefix, to pick a path for a product.
func (s *DataStorageService) Browse(ctx context.Context, id, prefix, pageToken string, pageSize int) (*dto.StorageObjectsResponse, error) {
	principal, err := auth.RequireAuthenticated(ctx)
	if err != nil {
		return nil, err
	}
	if pageSize < 0 || pageSize > maxBrowsePageSize {
		return nil, httpx.BadRequest("pageSize must be between 1 and %d", maxBrowsePageSize)
	}
	st, err := s.requireStorage(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, err := s.require(ctx, st, sharingmodel.AccessPermissionRead); err != nil {
		return nil, err
	}
	opened, err := s.opener.open(ctx, st, principal.Name)
	if err != nil {
		return nil, err
	}
	defer opened.Store.Close()
	page, err := storage.Browse(ctx, opened.Store, prefix, storage.BrowseOptions{PageToken: pageToken, PageSize: pageSize})
	if err != nil {
		if storage.Classify(err) == storage.ErrUnsupported {
			return nil, httpx.Conflict("Data storage %s cannot be listed", id)
		}
		return nil, StorageError(err, "Could not list data storage %s", id)
	}
	out := dto.ToStorageObjectsResponse(page)
	return &out, nil
}
