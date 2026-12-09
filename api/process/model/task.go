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

package model

import (
	"strings"

	"github.com/google/uuid"
	"gorm.io/gorm"

	data "github.com/apache/airavata/api/data/model"
)

type OnFailureAction string

const (
	OnFailureActionRetry OnFailureAction = "RETRY"
	OnFailureActionSkip  OnFailureAction = "SKIP"
	OnFailureActionExit  OnFailureAction = "EXIT"
)

// Valid reports whether a is a recognised action.
func (a OnFailureAction) Valid() bool {
	switch a {
	case OnFailureActionRetry, OnFailureActionSkip, OnFailureActionExit:
		return true
	}
	return false
}

type DataStagingTask struct {
	ID string `gorm:"column:task_id;primaryKey;type:varchar(36)" json:"taskId"`

	ProcessID *string  `gorm:"column:process_id;type:varchar(36);index" json:"processId,omitempty"`
	Process   *Process `gorm:"references:ID;constraint:OnDelete:CASCADE,OnUpdate:CASCADE" json:"process,omitempty"`

	// Each end is addressed by data-storage id alone: a storage carries the host, the
	// login user and the key it is reached under, so there is no separate credential to
	// name here.
	SourceDataStorageID   *string               `gorm:"column:source_data_storage_id;type:varchar(36);index" json:"sourceDataStorageId,omitempty"`
	SourceDataStorageType *data.DataStorageType `gorm:"column:source_data_storage_type;type:varchar(32)" json:"sourceDataStorageType,omitempty"`

	DestinationDataStorageID   *string               `gorm:"column:destination_data_storage_id;type:varchar(36);index" json:"destinationDataStorageId,omitempty"`
	DestinationDataStorageType *data.DataStorageType `gorm:"column:destination_data_storage_type;type:varchar(32)" json:"destinationDataStorageType,omitempty"`

	// This could be a json array of file paths, or a single file path
	SourcePath *string `gorm:"column:source_path;type:text" json:"sourcePath,omitempty"`

	// This could be a json array of file paths, or a single file path
	DestinationPath *string `gorm:"column:destination_path;type:text" json:"destinationPath,omitempty"`

	// The action to take if the task fails. This is a string that can be used to determine what to do next.
	OnFailure  *OnFailureAction `gorm:"column:on_failure;type:varchar(32)" json:"onFailure,omitempty"`
	RetryCount *int             `gorm:"column:retry_count;type:int" json:"retryCount,omitempty"`

	// Determines the order of execution of tasks within a process. Lower numbers are executed first. Tasks with the same order number are executed in parallel.
	TaskOrder *int `gorm:"column:task_order;type:int" json:"taskOrder,omitempty"`

	// The staging model. One side of a task is a data storage (or nothing, for an output
	// tracked in place) and the other the run's work area. The six columns above are
	// still written for the previous release; a row written without these is read
	// through LegacyShape.
	Direction     *StagingDirection `gorm:"column:direction;type:varchar(16)" json:"direction,omitempty"`
	MappingID     *string           `gorm:"column:mapping_id;type:varchar(36)" json:"mappingId,omitempty"`
	DataProductID *string           `gorm:"column:data_product_id;type:varchar(36);index" json:"dataProductId,omitempty"`
	DataProduct   *data.DataProduct `gorm:"foreignKey:DataProductID;references:ID;constraint:OnDelete:SET NULL,OnUpdate:CASCADE" json:"-"`
	DataStorageID *string           `gorm:"column:data_storage_id;type:varchar(36);index" json:"dataStorageId,omitempty"`
	DataStorage   *data.DataStorage `gorm:"foreignKey:DataStorageID;references:ID;constraint:OnDelete:SET NULL,OnUpdate:CASCADE" json:"-"`
	// StorageURI is a display snapshot (scp://user@host/path) that survives deletions.
	StorageURI  *string `gorm:"column:storage_uri;type:text" json:"storageUri,omitempty"`
	StoragePath *string `gorm:"column:storage_path;type:text" json:"storagePath,omitempty"`
	ComputePath *string `gorm:"column:compute_path;type:text" json:"computePath,omitempty"`
	IsDirectory bool    `gorm:"column:is_directory;not null;default:false" json:"isDirectory"`

	Strategy  *TransferStrategy `gorm:"column:strategy;type:varchar(32)" json:"strategy,omitempty"`
	RelayMode *string           `gorm:"column:relay_mode;type:varchar(16)" json:"relayMode,omitempty"`

	BytesTotal   *int64 `gorm:"column:bytes_total" json:"bytesTotal,omitempty"`
	BytesDone    *int64 `gorm:"column:bytes_done" json:"bytesDone,omitempty"`
	ObjectsTotal *int64 `gorm:"column:objects_total" json:"objectsTotal,omitempty"`
	ObjectsDone  *int64 `gorm:"column:objects_done" json:"objectsDone,omitempty"`

	// Verification is what the transfer actually proved: CHECKSUM, PART_CHECKSUMS or SIZE_ONLY.
	Verification *string `gorm:"column:verification;type:varchar(32)" json:"verification,omitempty"`
	// SourceVersion records the source's revision and checksum observed at transfer.
	SourceVersion *string `gorm:"column:source_version;type:text" json:"sourceVersion,omitempty"`
}

// StagingDirection says which way a staging task moves data.
type StagingDirection string

const (
	StageIn  StagingDirection = "STAGE_IN"
	StageOut StagingDirection = "STAGE_OUT"
)

// TransferStrategy is how a staging task's bytes move, chosen at plan time.
type TransferStrategy string

const (
	StrategyRelay      TransferStrategy = "RELAY"
	StrategyDirect     TransferStrategy = "DIRECT"
	StrategyServerCopy TransferStrategy = "SERVER_COPY"
	StrategyInPlace    TransferStrategy = "IN_PLACE"
	StrategyMount      TransferStrategy = "MOUNT"
)

// LegacyShape fills the staging-model fields of a row written by a release that knew only
// the six source/destination columns, so both shapes are executed the same way.
func (t *DataStagingTask) LegacyShape() {
	if t.Direction != nil || t.SourceDataStorageType == nil || t.DestinationDataStorageType == nil {
		return
	}
	src, dst := *t.SourceDataStorageType, *t.DestinationDataStorageType
	in, out := StageIn, StageOut
	relay, inPlace := StrategyRelay, StrategyInPlace
	sameSide := ptrValue(t.SourceDataStorageID) == ptrValue(t.DestinationDataStorageID) &&
		ptrValue(t.SourcePath) == ptrValue(t.DestinationPath)
	switch {
	// Only a same-path HPC-to-HPC task is in place; others stage an earlier run's output in.
	case src == data.DataStorageTypeHPC && dst == data.DataStorageTypeHPC && sameSide:
		t.Direction, t.Strategy = &out, &inPlace
		t.ComputePath, t.StoragePath = t.SourcePath, t.SourcePath
	// Neither side is the work area: a copy between two storages, with no direction.
	case src != data.DataStorageTypeHPC && dst != data.DataStorageTypeHPC:
		t.Strategy = &relay
	case dst == data.DataStorageTypeHPC:
		t.Direction, t.Strategy = &in, &relay
		t.StoragePath, t.ComputePath = t.SourcePath, t.DestinationPath
		// An HPC source is a cluster config, which the executor reads from the old columns.
		if src != data.DataStorageTypeHPC {
			t.DataStorageID = t.SourceDataStorageID
		}
	default:
		t.Direction, t.Strategy = &out, &relay
		t.DataStorageID, t.StoragePath, t.ComputePath = t.DestinationDataStorageID, t.DestinationPath, t.SourcePath
	}
}

// Sides returns the six source/destination columns, to tell whether an edit changed them.
func (t *DataStagingTask) Sides() [6]string {
	typ := func(p *data.DataStorageType) string {
		if p == nil {
			return ""
		}
		return string(*p)
	}
	return [6]string{ptrValue(t.SourceDataStorageID), typ(t.SourceDataStorageType), ptrValue(t.SourcePath),
		ptrValue(t.DestinationDataStorageID), typ(t.DestinationDataStorageType), ptrValue(t.DestinationPath)}
}

// Reshape re-derives the staging fields from edited source/destination columns.
func (t *DataStagingTask) Reshape() {
	planned := t.Strategy
	t.Direction, t.Strategy, t.DataStorageID, t.StoragePath, t.ComputePath, t.StorageURI = nil, nil, nil, nil, nil, nil
	t.LegacyShape()
	if planned != nil && t.Strategy != nil && *planned != StrategyInPlace && *t.Strategy != StrategyInPlace {
		t.Strategy = planned
	}
}

// ProductMoved reports a product re-pointed away from where this task stages it.
func (t *DataStagingTask) ProductMoved(product *data.DataProduct) bool {
	if t.StoragePath == nil {
		return false
	}
	var at *string
	if t.DataStorageID != nil {
		at = product.DataStorageID
		if product.DataStorageType == data.DataStorageTypeHPC {
			at = nil
		}
		if at == nil || *at != *t.DataStorageID {
			return true
		}
	} else {
		config := t.clusterSide()
		if config == nil {
			return true
		}
		if at = product.InPlaceConfigID(); at == nil || *at != *config {
			return true
		}
	}
	return product.Path == nil || strings.TrimSuffix(*product.Path, "/") != strings.TrimSuffix(*t.StoragePath, "/")
}

// clusterSide names the cluster config a task's product side is on, from the previous-release columns.
func (t *DataStagingTask) clusterSide() *string {
	id, typ := t.DestinationDataStorageID, t.DestinationDataStorageType
	if t.Direction != nil && *t.Direction == StageIn {
		id, typ = t.SourceDataStorageID, t.SourceDataStorageType
	}
	if typ == nil || *typ != data.DataStorageTypeHPC {
		return nil
	}
	return id
}

// StorageToStorage reports a task copying between two data storages, without the work area.
func (t *DataStagingTask) StorageToStorage() bool {
	return t.Direction == nil && t.SourceDataStorageType != nil && t.DestinationDataStorageType != nil &&
		*t.SourceDataStorageType != data.DataStorageTypeHPC && *t.DestinationDataStorageType != data.DataStorageTypeHPC
}

func ptrValue(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// DataStagingObject records one object of a staging task whose transfer was verified. A
// retry skips objects recorded here that the destination listing still shows unchanged.
type DataStagingObject struct {
	TaskID string           `gorm:"column:task_id;primaryKey;type:varchar(36)" json:"taskId"`
	Task   *DataStagingTask `gorm:"foreignKey:TaskID;references:ID;constraint:OnDelete:CASCADE,OnUpdate:CASCADE" json:"-"`
	Path   string           `gorm:"column:path;primaryKey;type:text" json:"path"`

	SizeBytes   int64   `gorm:"column:size_bytes;not null" json:"sizeBytes"`
	SHA256      *string `gorm:"column:sha256;type:varchar(64)" json:"sha256,omitempty"`
	CRC32C      *string `gorm:"column:crc32c;type:varchar(16)" json:"crc32c,omitempty"`
	Revision    *string `gorm:"column:revision;type:varchar(255)" json:"revision,omitempty"`
	CompletedAt int64   `gorm:"column:completed_at;not null" json:"completedAt"`
	// Verification is what this object's transfer proved; empty on rows written before it was kept.
	Verification *string `gorm:"column:verification;type:varchar(32)" json:"verification,omitempty"`
}

// TableName returns the table backing DataStagingObject.
func (DataStagingObject) TableName() string { return "data_staging_objects" }

type JobSubmissionTask struct {
	ID string `gorm:"column:task_id;primaryKey;type:varchar(36)" json:"taskId"`

	ProcessID *string  `gorm:"column:process_id;type:varchar(36);index" json:"processId,omitempty"`
	Process   *Process `gorm:"references:ID;constraint:OnDelete:CASCADE,OnUpdate:CASCADE" json:"process,omitempty"`

	JobId *string `gorm:"column:job_id;type:varchar(255)" json:"jobId,omitempty"`

	WorkingDir *string `gorm:"column:working_dir;type:varchar(1024)" json:"workingDir,omitempty"`

	// Script is the batch script the task last built and submitted, recorded by the
	// server so a run can be inspected afterwards.
	Script *string `gorm:"column:script;type:text" json:"script,omitempty"`

	OnFailure  *OnFailureAction `gorm:"column:on_failure;type:varchar(32)" json:"onFailure,omitempty"`
	RetryCount *int             `gorm:"column:retry_count;type:int" json:"retryCount,omitempty"`

	TaskOrder *int `gorm:"column:task_order;type:int" json:"taskOrder,omitempty"`
}

type JobMonitoringTask struct {
	ID string `gorm:"column:task_id;primaryKey;type:varchar(36)" json:"taskId"`

	ProcessID *string  `gorm:"column:process_id;type:varchar(36);index" json:"processId,omitempty"`
	Process   *Process `gorm:"references:ID;constraint:OnDelete:CASCADE,OnUpdate:CASCADE" json:"process,omitempty"`

	JobId      *string          `gorm:"column:job_id;type:varchar(255)" json:"jobId,omitempty"`
	OnFailure  *OnFailureAction `gorm:"column:on_failure;type:varchar(32)" json:"onFailure,omitempty"`
	RetryCount *int             `gorm:"column:retry_count;type:int" json:"retryCount,omitempty"`

	TaskOrder *int `gorm:"column:task_order;type:int" json:"taskOrder,omitempty"`
}

// Runs an interactive command on the remote cluster. Use this to fiter output of the running job
type InteractiveCommandTask struct {
	ID string `gorm:"column:task_id;primaryKey;type:varchar(36)" json:"taskId"`

	ProcessID *string  `gorm:"column:process_id;type:varchar(36);index" json:"processId,omitempty"`
	Process   *Process `gorm:"references:ID;constraint:OnDelete:CASCADE,OnUpdate:CASCADE" json:"process,omitempty"`

	Command    *string          `gorm:"column:command;type:text" json:"command,omitempty"`
	Output     *string          `gorm:"column:output;type:text" json:"output,omitempty"`
	OnFailure  *OnFailureAction `gorm:"column:on_failure;type:varchar(32)" json:"onFailure,omitempty"`
	RetryCount *int             `gorm:"column:retry_count;type:int" json:"retryCount,omitempty"`

	TaskOrder *int `gorm:"column:task_order;type:int" json:"taskOrder,omitempty"`
}

// TableName returns the table backing DataStagingTask.
func (DataStagingTask) TableName() string { return "data_staging_tasks" }

// BeforeCreate assigns a UUID when none was supplied.
func (t *DataStagingTask) BeforeCreate(*gorm.DB) error {
	if t.ID == "" {
		t.ID = uuid.NewString()
	}
	return nil
}

// BelongsTo reports whether this task is part of processID. The scoping is what stops
// a task id from one process being reached through another process's path.
func (t *DataStagingTask) BelongsTo(processID string) bool {
	return t.ProcessID != nil && *t.ProcessID == processID
}

// TableName returns the table backing JobSubmissionTask.
func (JobSubmissionTask) TableName() string { return "job_submission_tasks" }

// BeforeCreate assigns a UUID when none was supplied.
func (t *JobSubmissionTask) BeforeCreate(*gorm.DB) error {
	if t.ID == "" {
		t.ID = uuid.NewString()
	}
	return nil
}

// BelongsTo reports whether this task is part of processID. The scoping is what stops
// a task id from one process being reached through another process's path.
func (t *JobSubmissionTask) BelongsTo(processID string) bool {
	return t.ProcessID != nil && *t.ProcessID == processID
}

// TableName returns the table backing JobMonitoringTask.
func (JobMonitoringTask) TableName() string { return "job_monitoring_tasks" }

// BeforeCreate assigns a UUID when none was supplied.
func (t *JobMonitoringTask) BeforeCreate(*gorm.DB) error {
	if t.ID == "" {
		t.ID = uuid.NewString()
	}
	return nil
}

// BelongsTo reports whether this task is part of processID. The scoping is what stops
// a task id from one process being reached through another process's path.
func (t *JobMonitoringTask) BelongsTo(processID string) bool {
	return t.ProcessID != nil && *t.ProcessID == processID
}

// TableName returns the table backing InteractiveCommandTask.
func (InteractiveCommandTask) TableName() string { return "interactive_command_tasks" }

// BeforeCreate assigns a UUID when none was supplied.
func (t *InteractiveCommandTask) BeforeCreate(*gorm.DB) error {
	if t.ID == "" {
		t.ID = uuid.NewString()
	}
	return nil
}

// BelongsTo reports whether this task is part of processID. The scoping is what stops
// a task id from one process being reached through another process's path.
func (t *InteractiveCommandTask) BelongsTo(processID string) bool {
	return t.ProcessID != nil && *t.ProcessID == processID
}

// TaskType names which of the four task tables a TaskStatus points into.
type TaskType string

const (
	TaskTypeDataStaging        TaskType = "DATA_STAGING"
	TaskTypeJobSubmission      TaskType = "JOB_SUBMISSION"
	TaskTypeJobMonitoring      TaskType = "JOB_MONITORING"
	TaskTypeInteractiveCommand TaskType = "INTERACTIVE_COMMAND"
)

// Valid reports whether t is a recognised task type.
func (t TaskType) Valid() bool {
	switch t {
	case TaskTypeDataStaging, TaskTypeJobSubmission, TaskTypeJobMonitoring, TaskTypeInteractiveCommand:
		return true
	}
	return false
}

type TaskStatusType string

const (
	TaskStatusTypeCreated   TaskStatusType = "CREATED"
	TaskStatusTypeExecuting TaskStatusType = "EXECUTING"
	// The task is blocked on something outside the workflow, such as an interactive
	// authentication, and resumes once it arrives.
	TaskStatusTypePaused    TaskStatusType = "PAUSED"
	TaskStatusTypeCompleted TaskStatusType = "COMPLETED"
	TaskStatusTypeFailed    TaskStatusType = "FAILED"
	TaskStatusTypeCanceled  TaskStatusType = "CANCELED"
)

// Valid reports whether s is a recognised task status.
func (s TaskStatusType) Valid() bool {
	switch s {
	case TaskStatusTypeCreated, TaskStatusTypeExecuting, TaskStatusTypePaused,
		TaskStatusTypeCompleted, TaskStatusTypeFailed, TaskStatusTypeCanceled:
		return true
	}
	return false
}

// TaskStatus is one entry in a task's status history.
//
// The four task kinds live in four tables, so TaskID cannot carry a foreign key; TaskType
// says which table it names. Cleanup is split accordingly: deleting a process cascades
// through ProcessID, and deleting a single task removes its history in the task's
// AfterDelete.
type TaskStatus struct {
	ID string `gorm:"column:task_status_id;primaryKey;type:varchar(36)" json:"taskStatusId"`

	TaskID   string   `gorm:"column:task_id;type:varchar(36);not null;index" json:"taskId"`
	TaskType TaskType `gorm:"column:task_type;type:varchar(32);not null" json:"taskType"`

	ProcessID *string  `gorm:"column:process_id;type:varchar(36);index" json:"processId,omitempty"`
	Process   *Process `gorm:"references:ID;constraint:OnDelete:CASCADE,OnUpdate:CASCADE" json:"-"`

	Status *TaskStatusType `gorm:"column:status;type:varchar(255)" json:"status,omitempty"`
	Log    *string         `gorm:"column:log;type:text" json:"log,omitempty"`

	// The time the status was recorded, in milliseconds since the epoch.
	Timestamp *int64 `gorm:"column:timestamp" json:"timestamp,omitempty"`
}

// TableName returns the table backing TaskStatus.
func (TaskStatus) TableName() string { return "task_statuses" }

// BeforeCreate assigns a UUID when none was supplied.
func (s *TaskStatus) BeforeCreate(*gorm.DB) error {
	if s.ID == "" {
		s.ID = uuid.NewString()
	}
	return nil
}

// deleteTaskStatuses removes the status history of one task. It stands in for the
// cascade TaskStatus.TaskID cannot declare.
func deleteTaskStatuses(tx *gorm.DB, taskID string) error {
	if taskID == "" {
		return nil
	}
	return tx.Where("task_id = ?", taskID).Delete(&TaskStatus{}).Error
}

// AfterDelete removes the task's status history.
func (t *DataStagingTask) AfterDelete(tx *gorm.DB) error { return deleteTaskStatuses(tx, t.ID) }

// AfterDelete removes the task's status history.
func (t *JobSubmissionTask) AfterDelete(tx *gorm.DB) error { return deleteTaskStatuses(tx, t.ID) }

// AfterDelete removes the task's status history.
func (t *JobMonitoringTask) AfterDelete(tx *gorm.DB) error { return deleteTaskStatuses(tx, t.ID) }

// AfterDelete removes the task's status history.
func (t *InteractiveCommandTask) AfterDelete(tx *gorm.DB) error {
	return deleteTaskStatuses(tx, t.ID)
}
