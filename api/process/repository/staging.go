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
	"strings"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/apache/airavata/api/process/model"
)

// StagingObjectRepository reads and writes the per-object records of staging tasks.
type StagingObjectRepository struct{ db *gorm.DB }

// NewStagingObjectRepository returns a repository over data_staging_objects.
func NewStagingObjectRepository(db *gorm.DB) *StagingObjectRepository {
	return &StagingObjectRepository{db: db}
}

// FindByTaskID returns every object recorded for a task.
func (r *StagingObjectRepository) FindByTaskID(ctx context.Context, taskID string) ([]model.DataStagingObject, error) {
	var out []model.DataStagingObject
	err := r.db.WithContext(ctx).Where("task_id = ?", taskID).Find(&out).Error
	return out, err
}

// Upsert records an object, replacing an earlier record of the same path.
func (r *StagingObjectRepository) Upsert(ctx context.Context, o *model.DataStagingObject) error {
	return r.db.WithContext(ctx).Clauses(clause.OnConflict{UpdateAll: true}).Create(o).Error
}

// UpdateProgress writes a task's running totals and outcome. Only non-nil fields change.
func (r *StagingObjectRepository) UpdateProgress(ctx context.Context, taskID string, fields map[string]any) error {
	if len(fields) == 0 {
		return nil
	}
	return r.db.WithContext(ctx).Model(&model.DataStagingTask{}).Where("task_id = ?", taskID).Updates(fields).Error
}

// activeTasks selects staging tasks of runs whose latest status is SUBMITTED or RUNNING.
func (r *StagingObjectRepository) activeTasks(ctx context.Context) *gorm.DB {
	return r.db.WithContext(ctx).Table("data_staging_tasks AS t").
		Joins("JOIN processes p ON p.process_id = t.process_id").
		Joins("JOIN process_statuses s ON s.process_status_id = p.last_status_id").
		Where("s.status IN ?", []model.ProcessStatusType{model.ProcessStatusTypeSubmitted, model.ProcessStatusTypeRunning})
}

// CountActiveByDataProduct counts unfinished runs' staging tasks that use a product: by
// its id, or, for a row the previous release wrote, by its location (location id and path).
func (r *StagingObjectRepository) CountActiveByDataProduct(ctx context.Context, productID, locationID, path string) (int64, error) {
	var n int64
	q := r.activeTasks(ctx)
	if locationID == "" || path == "" {
		q = q.Where("t.data_product_id = ?", productID)
	} else {
		paths := []string{strings.TrimSuffix(path, "/"), strings.TrimSuffix(path, "/") + "/"}
		q = q.Where("t.data_product_id = ? OR (t.source_data_storage_id = ? AND t.source_path IN ?) OR (t.destination_data_storage_id = ? AND t.destination_path IN ?)",
			productID, locationID, paths, locationID, paths)
	}
	err := q.Count(&n).Error
	return n, err
}

// CountLiveInPlace counts live runs other than exceptProcessID still producing a product tracked in place.
func (r *StagingObjectRepository) CountLiveInPlace(ctx context.Context, productID, exceptProcessID string) (int64, error) {
	var n int64
	err := r.activeTasks(ctx).Where("t.data_product_id = ? AND t.strategy = ? AND t.process_id <> ?",
		productID, model.StrategyInPlace, exceptProcessID).Count(&n).Error
	return n, err
}

// CountActiveByDataStorage counts unfinished runs' staging tasks that use a storage, in
// either the new shape or the old one a previous release writes.
func (r *StagingObjectRepository) CountActiveByDataStorage(ctx context.Context, storageID string) (int64, error) {
	var n int64
	err := r.activeTasks(ctx).
		Where("t.data_storage_id = ? OR (t.source_data_storage_type <> 'HPC' AND t.source_data_storage_id = ?) OR (t.destination_data_storage_type <> 'HPC' AND t.destination_data_storage_id = ?)",
			storageID, storageID, storageID).
		Count(&n).Error
	return n, err
}
