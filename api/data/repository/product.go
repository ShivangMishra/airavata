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

// Package repository reads and writes registered datasets, the storages they live on,
// and the sharing rows that open either up.
package repository

import (
	"context"

	"gorm.io/gorm"

	model "github.com/apache/airavata/api/data/model"
)

// DataProductRepository reads and writes registered datasets.
type DataProductRepository struct{ db *gorm.DB }

// NewDataProductRepository returns a repository backed by db.
func NewDataProductRepository(db *gorm.DB) *DataProductRepository {
	return &DataProductRepository{db: db}
}

// WithTx returns a repository bound to tx.
func (r *DataProductRepository) WithTx(tx *gorm.DB) *DataProductRepository {
	return &DataProductRepository{db: tx}
}

// FindAll returns every product across every owner.
func (r *DataProductRepository) FindAll(ctx context.Context) ([]model.DataProduct, error) {
	var out []model.DataProduct
	err := r.db.WithContext(ctx).Find(&out).Error
	return out, err
}

// FindByID returns one product, or gorm.ErrRecordNotFound.
func (r *DataProductRepository) FindByID(ctx context.Context, id string) (*model.DataProduct, error) {
	var out model.DataProduct
	if err := r.db.WithContext(ctx).First(&out, "data_id = ?", id).Error; err != nil {
		return nil, err
	}
	return &out, nil
}

// FindByOwnerID returns every product owned by one user.
func (r *DataProductRepository) FindByOwnerID(ctx context.Context, userID string) ([]model.DataProduct, error) {
	var out []model.DataProduct
	err := r.db.WithContext(ctx).Where("user_id = ?", userID).Find(&out).Error
	return out, err
}

// FindByDataStorageID returns every product staged on one storage. It is what makes
// deleting a storage still in use reportable as a conflict.
func (r *DataProductRepository) FindByDataStorageID(ctx context.Context, storageID string) ([]model.DataProduct, error) {
	var out []model.DataProduct
	err := r.db.WithContext(ctx).Where("data_storage_id = ?", storageID).Find(&out).Error
	return out, err
}

// FindByIDsExcludingOwner returns the products named by ids that userID does not own.
//
// The ids come from the sharing table, which no longer knows what kind of record it is
// opening up beyond its type tag; this turns them back into entities. Data products the
// caller owns are dropped, because ownership is not a share and the caller asking
// "what has been shared with me?" already has /me for their own.
func (r *DataProductRepository) FindByIDsExcludingOwner(ctx context.Context, ids []string, userID string) ([]model.DataProduct, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	var out []model.DataProduct
	err := r.db.WithContext(ctx).
		Where("data_id IN ? AND (user_id IS NULL OR user_id <> ?)", ids, userID).
		Find(&out).Error
	return out, err
}

// ForgetVerifiedOnStorage clears what transfers verified on every product of a storage
// that now points somewhere else.
func (r *DataProductRepository) ForgetVerifiedOnStorage(ctx context.Context, storageID string) error {
	return r.db.WithContext(ctx).Model(&model.DataProduct{}).
		Where("data_storage_id = ? AND data_storage_type <> ?", storageID, model.DataStorageTypeHPC).
		Updates(map[string]any{"size_bytes": nil, "checksum": nil, "version_id": nil, "verified_at": nil}).Error
}

// Save inserts or updates a product.
func (r *DataProductRepository) Save(ctx context.Context, p *model.DataProduct) error {
	return r.db.WithContext(ctx).Save(p).Error
}

// RecordVerified writes what a transfer verified, only while the row still names p's storage, path and kind.
func (r *DataProductRepository) RecordVerified(ctx context.Context, p *model.DataProduct) (bool, error) {
	q := r.db.WithContext(ctx).Model(&model.DataProduct{}).
		Where("data_id = ? AND is_file = ? AND data_storage_type = ?", p.ID, p.IsFile, p.DataStorageType)
	q = whereEqual(q, "data_storage_id", p.DataStorageID)
	q = whereEqual(q, "compute_config_id", p.ComputeConfigID)
	q = whereEqual(q, "path", p.Path)
	res := q.Updates(map[string]any{
		"provision_status": p.ProvisionStatus,
		"size_bytes":       p.SizeBytes,
		"checksum":         p.Checksum,
		"version_id":       p.VersionID,
		"verified_at":      p.VerifiedAt,
	})
	return res.RowsAffected == 1, res.Error
}

func whereEqual(q *gorm.DB, column string, v *string) *gorm.DB {
	if v == nil {
		return q.Where(column + " IS NULL")
	}
	return q.Where(column+" = ?", *v)
}

// DeleteUnmoved removes p only while it still names the storage, type and path it was read with.
func (r *DataProductRepository) DeleteUnmoved(ctx context.Context, p *model.DataProduct) (bool, error) {
	q := r.db.WithContext(ctx).Where("data_id = ? AND data_storage_type = ?", p.ID, p.DataStorageType)
	q = whereEqual(q, "data_storage_id", p.DataStorageID)
	q = whereEqual(q, "compute_config_id", p.ComputeConfigID)
	q = whereEqual(q, "path", p.Path)
	res := q.Delete(&model.DataProduct{})
	return res.RowsAffected == 1, res.Error
}

// Delete removes a product.
func (r *DataProductRepository) Delete(ctx context.Context, p *model.DataProduct) error {
	return r.db.WithContext(ctx).Delete(p).Error
}
