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

package repository

import (
	"context"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	model "github.com/apache/airavata/api/data/model"
)

// DataStorageRepository reads and writes storages; a kind filter of "" matches every kind.
type DataStorageRepository struct{ db *gorm.DB }

// NewDataStorageRepository returns a repository backed by db.
func NewDataStorageRepository(db *gorm.DB) *DataStorageRepository {
	return &DataStorageRepository{db: db}
}

// WithTx returns a repository bound to tx.
func (r *DataStorageRepository) WithTx(tx *gorm.DB) *DataStorageRepository {
	return &DataStorageRepository{db: tx}
}

func (r *DataStorageRepository) withReferences(ctx context.Context, kind string) *gorm.DB {
	q := r.db.WithContext(ctx).Preload("SSHCredential").Preload("Credential")
	if kind != "" {
		q = q.Where("kind = ?", kind)
	}
	return q
}

// FindAll returns every storage of kind.
func (r *DataStorageRepository) FindAll(ctx context.Context, kind string) ([]model.DataStorage, error) {
	var out []model.DataStorage
	err := r.withReferences(ctx, kind).Find(&out).Error
	return out, err
}

// FindByID returns one storage, or gorm.ErrRecordNotFound.
func (r *DataStorageRepository) FindByID(ctx context.Context, id string) (*model.DataStorage, error) {
	var out model.DataStorage
	if err := r.withReferences(ctx, "").First(&out, "data_id = ?", id).Error; err != nil {
		return nil, err
	}
	return &out, nil
}

// FindByOwnerID returns every storage of kind owned by one user.
func (r *DataStorageRepository) FindByOwnerID(ctx context.Context, userID, kind string) ([]model.DataStorage, error) {
	var out []model.DataStorage
	err := r.withReferences(ctx, kind).Where("user_id = ?", userID).Find(&out).Error
	return out, err
}

// FindByIDsExcludingOwner returns the storages of kind named by ids that userID does not own.
func (r *DataStorageRepository) FindByIDsExcludingOwner(ctx context.Context, ids []string, userID, kind string) ([]model.DataStorage, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	var out []model.DataStorage
	err := r.withReferences(ctx, kind).
		Where("data_id IN ? AND (user_id IS NULL OR user_id <> ?)", ids, userID).
		Find(&out).Error
	return out, err
}

// CountByKeyID reports how many storages present one SSH credential.
func (r *DataStorageRepository) CountByKeyID(ctx context.Context, keyID string) (int64, error) {
	var n int64
	err := r.db.WithContext(ctx).Model(&model.DataStorage{}).
		Where("ssh_credential_id = ?", keyID).Count(&n).Error
	return n, err
}

// CountByCredentialID reports how many storages present one generic credential.
func (r *DataStorageRepository) CountByCredentialID(ctx context.Context, credentialID string) (int64, error) {
	var n int64
	err := r.db.WithContext(ctx).Model(&model.DataStorage{}).
		Where("credential_id = ?", credentialID).Count(&n).Error
	return n, err
}

// Save inserts or updates a storage. Associations are never written through it.
func (r *DataStorageRepository) Save(ctx context.Context, s *model.DataStorage) error {
	return r.db.WithContext(ctx).Omit(clause.Associations).Save(s).Error
}

// Delete removes a storage.
func (r *DataStorageRepository) Delete(ctx context.Context, s *model.DataStorage) error {
	return r.db.WithContext(ctx).Delete(s).Error
}
