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
	"fmt"
	"io"
	"net/http"
	"path"
	"time"

	"gorm.io/gorm"

	"github.com/apache/airavata/internal/auth"
	"github.com/apache/airavata/internal/httpx"
	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/transfer"

	dto "github.com/apache/airavata/api/data/dto"
	model "github.com/apache/airavata/api/data/model"
	"github.com/apache/airavata/api/data/repository"
	iamrepo "github.com/apache/airavata/api/iam/repository"
	sharingmodel "github.com/apache/airavata/api/sharing/model"
	sharingrepo "github.com/apache/airavata/api/sharing/repository"
	sharingsvc "github.com/apache/airavata/api/sharing/service"
)

// Download is the handle a caller streams a product's bytes from.
type Download struct {
	FileName string
	Size     int64

	io.ReadCloser
}

// DataTransferService moves a product's bytes between a client and its storage. Bytes
// stream through the server; nothing is staged on its disk except an upload of unknown
// size to a storage that needs the size first (the copy engine's bounded spool).
type DataTransferService struct {
	productAccess
	db         *gorm.DB
	storages   *repository.DataStorageRepository
	principals Principals
	opener     *StorageOpener
	engine     *transfer.Engine
	// maxUpload caps one upload through the server; 0 is unlimited.
	maxUpload int64
}

// NewDataTransferService returns a transfer service.
func NewDataTransferService(
	db *gorm.DB,
	products *repository.DataProductRepository,
	storages *repository.DataStorageRepository,
	sharing *sharingrepo.Repository,
	members *iamrepo.GroupMemberRepository,
	principals Principals,
	opener *StorageOpener,
	engine *transfer.Engine,
	maxUploadBytes int64,
) *DataTransferService {
	return &DataTransferService{
		productAccess: productAccess{
			access:   sharingsvc.NewAccess(members),
			products: products,
			sharing:  sharing,
		},
		db:         db,
		storages:   storages,
		principals: principals,
		opener:     opener,
		engine:     engine,
		maxUpload:  maxUploadBytes,
	}
}

// requireContentWritable refuses a write to a storage that neither the caller nor the product's owner may write.
func (s *DataTransferService) requireContentWritable(ctx context.Context, product *model.DataProduct) error {
	return requireContentWritable(ctx, storageAccess{access: s.access, storages: s.storages, sharing: s.sharing}, s.principals, product)
}

// Download opens a stream of the product's content.
func (s *DataTransferService) Download(ctx context.Context, id string) (*Download, error) {
	product, err := s.requireProduct(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, _, err := s.require(ctx, product, sharingmodel.AccessPermissionRead); err != nil {
		return nil, err
	}
	st, p, err := s.openFile(ctx, product)
	if err != nil {
		return nil, err
	}
	r, info, err := st.NewReader(ctx, p, storage.ReadOptions{})
	if err != nil {
		st.Close()
		return nil, StorageError(err, "Could not read data product %s", product.ID)
	}
	return &Download{FileName: path.Base(p), Size: info.Size, ReadCloser: &storeReader{ReadCloser: r, store: st}}, nil
}

type storeReader struct {
	io.ReadCloser
	store storage.Store
}

func (r *storeReader) Close() error {
	err := r.ReadCloser.Close()
	if cerr := r.store.Close(); err == nil {
		err = cerr
	}
	return err
}

// Upload writes content to the product's path, replacing whatever was there only once
// every byte has arrived. size is the body's length, or -1 when unknown.
func (s *DataTransferService) Upload(ctx context.Context, id string, content io.Reader, size int64) (*dto.DataProductResponse, error) {
	product, err := s.requireProduct(ctx, id)
	if err != nil {
		return nil, err
	}
	held, _, err := s.require(ctx, product, sharingmodel.AccessPermissionWrite)
	if err != nil {
		return nil, err
	}
	if err := s.requireContentWritable(ctx, product); err != nil {
		return nil, err
	}
	if s.maxUpload > 0 {
		if size > s.maxUpload {
			return nil, uploadBodyError(&http.MaxBytesError{Limit: s.maxUpload})
		}
		content = http.MaxBytesReader(nil, io.NopCloser(content), s.maxUpload)
	}
	st, p, err := s.openFile(ctx, product)
	if err != nil {
		return nil, err
	}
	defer st.Close()

	body := &bodyReader{r: content}
	res, err := s.engine.Upload(ctx, body, size, st, p)
	if err != nil {
		if body.err != nil {
			return nil, uploadBodyError(body.err)
		}
		return nil, StorageError(err, "Could not write data product %s", product.ID)
	}

	provisioned := model.ProvisionStatusProvisioned
	now := time.Now().UnixMilli()
	product.ProvisionStatus = &provisioned
	product.SizeBytes, product.VerifiedAt = &res.Bytes, &now
	product.Checksum = optional(res.Checksum())
	product.VersionID = optional(res.Destination.VersionID)
	if err := s.recordVerified(ctx, product); err != nil {
		return nil, err
	}
	out := dto.ToDataProductResponseWith(product, string(held))
	return &out, nil
}

// recordVerified refuses to write over a product renamed, re-pointed or deleted during the transfer.
func (s *DataTransferService) recordVerified(ctx context.Context, p *model.DataProduct) error {
	ok, err := s.products.RecordVerified(ctx, p)
	if err != nil {
		return err
	}
	if !ok {
		return httpx.Conflict("Data product %s changed during the transfer; its record was not updated", p.ID)
	}
	return nil
}

func optional(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// bodyReader remembers a failure to read the client's body, which is the request's
// fault rather than the storage's.
type bodyReader struct {
	r   io.Reader
	err error
}

func (b *bodyReader) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		b.err = err
	}
	return n, err
}

func uploadBodyError(err error) error {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return &httpx.Error{
			Status:  http.StatusRequestEntityTooLarge,
			Message: fmt.Sprintf("Uploaded content exceeds the %d byte limit", tooLarge.Limit),
			Err:     err,
		}
	}
	if t, ok := transfer.IsTooLarge(err); ok {
		return &httpx.Error{Status: http.StatusRequestEntityTooLarge, Message: "Uploaded content: " + t.Error(), Err: err}
	}
	return httpx.BadRequest("Could not read the uploaded content: %v", err)
}

// openFile opens the store of a file product, acting for the caller.
func (s *DataTransferService) openFile(ctx context.Context, product *model.DataProduct) (storage.Store, string, error) {
	if !product.IsFile {
		return nil, "", httpx.BadRequest(
			"Data product %s is a directory: only a file data product can be uploaded or downloaded", product.ID)
	}
	principal, err := auth.RequireAuthenticated(ctx)
	if err != nil {
		return nil, "", err
	}
	return s.opener.OpenProduct(ctx, product, principal.Name)
}
