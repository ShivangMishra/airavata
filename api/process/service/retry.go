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
	"log/slog"
	"strings"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/apache/airavata/internal/httpx"
	"github.com/apache/airavata/internal/ptr"

	datadto "github.com/apache/airavata/api/data/dto"
	datamodel "github.com/apache/airavata/api/data/model"
	"github.com/apache/airavata/api/process/dto"
	procmodel "github.com/apache/airavata/api/process/model"
)

// RetryProcess starts again the workflow of a launched process that failed.
//
// Only the failed workflow is run again: a process whose job was submitted but whose
// completion failed runs its completion workflow, not a second submission. Inside it,
// each task that already completed is passed over rather than repeated (see
// execution.TaskTracker.Track), so a retry picks up at the step that failed.
//
// Owner-scoped like LaunchProcess, for the same reason. A process with a workflow still
// running, or none that failed, is refused with a conflict rather than started twice.
func (s *LaunchService) RetryProcess(ctx context.Context, processID string) (*dto.Response, error) {
	proc, err := s.processService.Get(ctx, processID)
	if err != nil {
		return nil, notFoundAs(err, "Process not found: %s", processID)
	}
	if err := s.requireOwnership(ctx, proc); err != nil {
		return nil, err
	}

	recorded, err := s.processWorkflows.FindByProcessID(ctx, processID)
	if err != nil {
		return nil, err
	}
	failed, err := s.lastStatusFailed(ctx, proc)
	if err != nil {
		return nil, err
	}
	workflowType, err := workflowToRetry(processID, recorded, failed)
	if err != nil {
		return nil, err
	}
	dataCtx, err := s.ownerContext(ctx, proc)
	if err != nil {
		return nil, err
	}
	if err := s.requireWritableStageOuts(dataCtx, proc); err != nil {
		return nil, err
	}

	// The new workflow is recorded RUNNING before it starts, so a second retry arriving
	// meanwhile sees it running and is refused. The workflow records RUNNING again when
	// it begins, which changes nothing, and then its outcome.
	workflowID := uuid.NewString()
	if _, err := s.processWorkflows.Record(ctx, processID, workflowID, workflowType,
		procmodel.ProcessWorkflowStatusTypeRunning); err != nil {
		return nil, err
	}
	// Recorded before the start, so it cannot overwrite the retried workflow's FAILED.
	status, log := procmodel.ProcessStatusTypeSubmitted, "Retrying the failed job submission"
	if workflowType == procmodel.ProcessWorkflowTypeJobCompletion {
		status, log = procmodel.ProcessStatusTypeRunning, "Retrying the failed job completion"
	}
	if _, err := s.statusService.Record(ctx, processID, status, ptr.To(log)); err != nil {
		return nil, err
	}
	if err := s.executionEngine.LaunchWorkflow(ctx, workflowID, processID, workflowType); err != nil {
		slog.Error("Failed to start retried workflow", "processId", processID, "workflowId", workflowID, "error", err)
		if _, recErr := s.processWorkflows.Record(ctx, processID, workflowID, workflowType,
			procmodel.ProcessWorkflowStatusTypeFailed); recErr != nil {
			slog.Error("Failed to record process workflow", "processId", processID, "workflowId", workflowID, "error", recErr)
		}
		s.recordStartFailed(ctx, processID)
		return nil, err
	}
	slog.Info("Retried process workflow", "processId", processID, "workflowId", workflowID, "workflowType", workflowType)
	return proc, nil
}

// workflowToRetry picks the workflow a retry runs again from the workflows recorded for
// a process, oldest first. Each workflow type is judged by its latest run, since an
// earlier failure that a later run of the same type got past needs nothing.
//
// Submission comes first: until a job is submitted there is nothing to complete. A
// completion is retried only once the submission succeeded, so the job is never
// submitted twice.
// TODO: Closely review later to generalize for other workflow types beyond submission and completion.
func workflowToRetry(processID string, recorded []procmodel.ProcessWorkflow, failed bool) (procmodel.ProcessWorkflowType, error) {
	latest := map[procmodel.ProcessWorkflowType]procmodel.ProcessWorkflowStatusType{}
	for _, w := range recorded {
		if w.WorkflowType == nil || w.Status == nil {
			continue
		}
		latest[*w.WorkflowType] = *w.Status
	}
	for _, status := range latest {
		if status == procmodel.ProcessWorkflowStatusTypeRunning && failed {
			return "", httpx.Conflict("Process %s failed and is still recording its outcome; retry in a moment", processID)
		}
		if status == procmodel.ProcessWorkflowStatusTypeRunning {
			return "", httpx.Conflict("Process %s has a workflow still running", processID)
		}
	}

	submission, launched := latest[procmodel.ProcessWorkflowTypeBatchJobSubmission]
	switch {
	case !launched:
		return "", httpx.Conflict("Process %s has not been launched", processID)
	case submission == procmodel.ProcessWorkflowStatusTypeFailed:
		return procmodel.ProcessWorkflowTypeBatchJobSubmission, nil
	case latest[procmodel.ProcessWorkflowTypeJobCompletion] == procmodel.ProcessWorkflowStatusTypeFailed:
		return procmodel.ProcessWorkflowTypeJobCompletion, nil
	}
	return "", httpx.Conflict("Process %s has no failed workflow to retry", processID)
}

// requireWritableStageOuts re-checks, as when each task was created, every output a retry
// may still write, and refuses a task whose product was re-pointed since launch.
func (s *LaunchService) requireWritableStageOuts(ctx context.Context, proc *dto.Response) error {
	configID := ""
	if proc.BatchProcess != nil {
		configID = proc.BatchProcess.SlurmClusterConfigID
	}
	tasks, err := s.dataStagingTasks.FindByProcessID(ctx, proc.ProcessID)
	if err != nil {
		return err
	}
	for i := range tasks {
		task := &tasks[i]
		task.LegacyShape()
		// An API-created or previous-release task has no mapping; it is checked on its storage.
		planned := task.MappingID != nil
		stageOut := task.Direction != nil && *task.Direction == procmodel.StageOut
		if planned && task.Strategy != nil && *task.Strategy == procmodel.StrategyInPlace {
			continue
		}
		if !planned && !stageOut && task.Direction != nil {
			continue
		}
		done, err := s.taskStatuses.HasStatus(ctx, task.ID, proc.ProcessID, procmodel.TaskStatusTypeCompleted)
		if err != nil {
			return err
		}
		if done {
			continue
		}
		if !planned {
			if err := requireStagingSide(ctx, s.dataStorageService, configID,
				task.DestinationDataStorageType, task.DestinationDataStorageID, true); err != nil {
				return err
			}
			continue
		}
		if task.DataProductID == nil {
			if !stageOut {
				continue
			}
			return httpx.Conflict("Output staging task %s stages a data product that has been deleted; launch a new process instead", task.ID)
		}
		if err := s.requireUnmoved(ctx, proc.ProcessID, task); err != nil {
			return err
		}
		if !stageOut {
			continue
		}
		product, err := s.dataProductService.Get(ctx, *task.DataProductID)
		if err != nil {
			return fmt.Errorf("Failed to find data product %s: %w", *task.DataProductID, err)
		}
		if err := requireWrite(product); err != nil {
			return err
		}
		// A task edited away from its product writes where the edit points, checked as at the edit.
		if writesTo(task, product) {
			if err := s.requireWritableOutput(ctx, proc.ProcessID, product.DataID); err != nil {
				return err
			}
		} else if err := requireStagingSide(ctx, s.dataStorageService, configID,
			task.DestinationDataStorageType, task.DestinationDataStorageID, true); err != nil {
			return err
		}
	}
	return nil
}

// requireUnmoved refuses a launch-planned task, never edited since, whose product was
// re-pointed after launch: the task would still read or write the old location.
func (s *LaunchService) requireUnmoved(ctx context.Context, processID string, task *procmodel.DataStagingTask) error {
	if task.StorageURI == nil {
		return nil
	}
	var product datamodel.DataProduct
	err := s.db.WithContext(ctx).Where("data_id = ?", *task.DataProductID).Take(&product).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if task.ProductMoved(&product) {
		return httpx.Conflict("Data product %s was moved after process %s was launched, and a retry would stage its old location; launch a new process instead",
			product.ID, processID)
	}
	return nil
}

// writesTo reports whether a stage-out's destination columns still name its product's location.
func writesTo(task *procmodel.DataStagingTask, product *datadto.DataProductResponse) bool {
	return task.DestinationDataStorageID != nil && product.DataStorageID != nil && product.Path != nil &&
		task.DestinationPath != nil && *task.DestinationDataStorageID == *product.DataStorageID &&
		strings.TrimSuffix(*task.DestinationPath, "/") == strings.TrimSuffix(*product.Path, "/")
}

// lastStatusFailed reports whether the process's latest status is FAILED.
func (s *LaunchService) lastStatusFailed(ctx context.Context, proc *dto.Response) (bool, error) {
	if proc.LastStatusID == nil {
		return false, nil
	}
	status, err := s.statusService.Get(ctx, proc.ProcessID, *proc.LastStatusID)
	if err != nil {
		return false, err
	}
	return status.Status != nil && *status.Status == procmodel.ProcessStatusTypeFailed, nil
}
