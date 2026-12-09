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

package workflows

import (
	"context"
	"errors"
	"testing"

	"github.com/cschleiden/go-workflows/tester"
	workflow "github.com/cschleiden/go-workflows/workflow"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	model "github.com/apache/airavata/api/process/model"
	processrepo "github.com/apache/airavata/api/process/repository"
	"github.com/apache/airavata/internal/db"
)

// runRecorded runs a workflow whose body returns bodyErr under recordingOutcome, with
// the real RecordWorkflowStatus activity writing to an in-memory database, and returns
// the workflow's error, the record it left and the process's latest status.
func runRecorded(t *testing.T, bodyErr error) (error, model.ProcessWorkflow, *model.ProcessStatusType) {
	t.Helper()
	wfErr, rec, status, _ := runRecordedIn(t, bodyErr, nil)
	return wfErr, rec, status
}

// runRecordedIn is runRecorded with setup run on the database first; it also returns the database.
func runRecordedIn(t *testing.T, bodyErr error, setup func(*gorm.DB)) (error, model.ProcessWorkflow, *model.ProcessStatusType, *gorm.DB) {
	t.Helper()
	gdb, err := gorm.Open(sqlite.Open("file::memory:?_pragma=foreign_keys(1)"), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if err := db.AutoMigrate(gdb); err != nil {
		t.Fatalf("automigrate: %v", err)
	}
	if setup != nil {
		setup(gdb)
	}
	proc := &model.Process{}
	if err := gdb.Create(proc).Error; err != nil {
		t.Fatalf("create process: %v", err)
	}

	w := New(nil, nil, nil, nil, processrepo.NewJobSubmissionTaskRepository(gdb), nil,
		processrepo.NewStatusRepository(gdb), processrepo.NewWorkflowRepository(gdb))
	wf := func(ctx workflow.Context, processID string) error {
		return w.recordingOutcome(ctx, processID, model.ProcessWorkflowTypeBatchJobSubmission,
			func() error { return bodyErr })
	}

	wft := tester.NewWorkflowTester[any](wf)
	for _, a := range []any{w.RecordWorkflowStatus, w.FailProcess} {
		if err := wft.Registry().RegisterActivity(a); err != nil {
			t.Fatalf("register activity: %v", err)
		}
	}
	wft.Execute(context.Background(), proc.ID)
	if !wft.WorkflowFinished() {
		t.Fatal("workflow did not finish")
	}
	_, wfErr := wft.WorkflowResult()

	var rows []model.ProcessWorkflow
	if err := gdb.Where("process_id = ?", proc.ID).Find(&rows).Error; err != nil {
		t.Fatalf("find process workflows: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("process workflows = %d, want one record updated in place", len(rows))
	}
	var latest model.Process
	if err := gdb.First(&latest, "process_id = ?", proc.ID).Error; err != nil {
		t.Fatalf("reload process: %v", err)
	}
	var status *model.ProcessStatusType
	if latest.LastStatusID != nil {
		var s model.ProcessStatus
		if err := gdb.First(&s, "process_status_id = ?", *latest.LastStatusID).Error; err != nil {
			t.Fatalf("load last status: %v", err)
		}
		status = s.Status
	}
	return wfErr, rows[0], status, gdb
}

func TestRecordingOutcomeMarksSuccess(t *testing.T) {
	wfErr, rec, procStatus := runRecorded(t, nil)
	if wfErr != nil {
		t.Fatalf("workflow error = %v, want nil", wfErr)
	}
	if procStatus != nil {
		t.Errorf("process status = %v, want none recorded by a successful workflow", *procStatus)
	}
	if rec.Status == nil || *rec.Status != model.ProcessWorkflowStatusTypeSucceeded {
		t.Errorf("status = %v, want SUCCEEDED", rec.Status)
	}
	if rec.WorkflowID == "" {
		t.Error("record names no workflow instance")
	}
}

func TestRecordingOutcomeMarksFailure(t *testing.T) {
	wfErr, rec, procStatus := runRecorded(t, errors.New("staging failed"))
	if wfErr == nil {
		t.Fatal("workflow error = nil, want the body's error passed through")
	}
	if rec.Status == nil || *rec.Status != model.ProcessWorkflowStatusTypeFailed {
		t.Errorf("status = %v, want FAILED", rec.Status)
	}
	if procStatus == nil || *procStatus != model.ProcessStatusTypeFailed {
		t.Errorf("process status = %v, want FAILED so the run stops counting as active", procStatus)
	}
}

// A failed workflow marks the process FAILED before its own record says FAILED: a retry
// is allowed once that record lands, and must not have its SUBMITTED overwritten.
func TestRecordingOutcomeFailsTheProcessBeforeTheWorkflow(t *testing.T) {
	_, _, _, gdb := runRecordedIn(t, errors.New("staging failed"), func(gdb *gorm.DB) {
		for _, stmt := range []string{
			`CREATE TABLE probe (workflow_status TEXT)`,
			`CREATE TRIGGER probe_failed AFTER INSERT ON process_statuses WHEN NEW.status = 'FAILED' BEGIN
				INSERT INTO probe SELECT COALESCE((SELECT status FROM process_workflows WHERE process_id = NEW.process_id), 'none');
			END`,
		} {
			if err := gdb.Exec(stmt).Error; err != nil {
				t.Fatalf("probe: %v", err)
			}
		}
	})
	var seen []string
	if err := gdb.Raw(`SELECT workflow_status FROM probe`).Scan(&seen).Error; err != nil {
		t.Fatalf("read probe: %v", err)
	}
	if len(seen) != 1 || seen[0] != string(model.ProcessWorkflowStatusTypeRunning) {
		t.Errorf("workflow record when the process was marked FAILED = %v, want [RUNNING]", seen)
	}
}

// A submission that failed after its job was submitted leaves the process alone: the job
// is live on the cluster, as master left it.
func TestRecordingOutcomeLeavesASubmittedJobsProcessAlone(t *testing.T) {
	_, rec, procStatus, _ := runRecordedIn(t, errors.New("monitoring setup failed"), func(gdb *gorm.DB) {
		if err := gdb.Exec(`CREATE TRIGGER submitted AFTER INSERT ON processes BEGIN
			INSERT INTO job_submission_tasks (task_id, process_id, job_id) VALUES ('submit-1', NEW.process_id, '1001');
		END`).Error; err != nil {
			t.Fatalf("trigger: %v", err)
		}
	})
	if rec.Status == nil || *rec.Status != model.ProcessWorkflowStatusTypeFailed {
		t.Errorf("workflow record = %v, want FAILED", rec.Status)
	}
	if procStatus != nil {
		t.Errorf("process status = %v, want none: the submitted job is still live", *procStatus)
	}
}

// A database blip while recording the outcome is retried, so the FAILED record that
// retry waits for is not lost.
func TestRecordingOutcomeRetriesALostRecord(t *testing.T) {
	blips := 3
	_, rec, _, _ := runRecordedIn(t, errors.New("staging failed"), func(gdb *gorm.DB) {
		if err := gdb.Callback().Update().Before("gorm:update").Register("blip", func(tx *gorm.DB) {
			if tx.Statement.Table == "process_workflows" && blips > 0 {
				blips--
				tx.AddError(errors.New("database blip"))
			}
		}); err != nil {
			t.Fatalf("callback: %v", err)
		}
	})
	if rec.Status == nil || *rec.Status != model.ProcessWorkflowStatusTypeFailed || blips != 0 {
		t.Errorf("workflow record after three failed writes = %v (%d blips left), want FAILED", rec.Status, blips)
	}
}
