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
	"encoding/json"
	"log/slog"
	"path"
	"strings"
	"time"

	"github.com/apache/airavata/api/process/repository"
	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/apache/airavata/internal/orchestration"

	"fmt"

	"github.com/apache/airavata/internal/auth"
	"github.com/apache/airavata/internal/httpx"
	"github.com/apache/airavata/internal/permission"
	"github.com/apache/airavata/internal/ptr"

	appdto "github.com/apache/airavata/api/application/dto"
	appmod "github.com/apache/airavata/api/application/model"
	appserv "github.com/apache/airavata/api/application/service"
	computesev "github.com/apache/airavata/api/compute/service"
	credentialsev "github.com/apache/airavata/api/credentials/service"
	datasev "github.com/apache/airavata/api/data/service"
	processdto "github.com/apache/airavata/api/process/dto"

	datadto "github.com/apache/airavata/api/data/dto"
	datamodel "github.com/apache/airavata/api/data/model"
	"github.com/apache/airavata/api/process/dto"
	procmodel "github.com/apache/airavata/api/process/model"
	sharingmodel "github.com/apache/airavata/api/sharing/model"
	"github.com/apache/airavata/internal/orchestration/workarea"
	"github.com/apache/airavata/internal/storage/transfer"
)

type LaunchService struct {
	db                     *gorm.DB
	processService         *ProcessService
	batchDeploymentService *appserv.BatchDeploymentService
	templateService        *appserv.TemplateService
	clusterService         *computesev.SlurmClusterService
	clusterConfigService   *computesev.SlurmClusterConfigService
	sshCredentialService   *credentialsev.SSHCredentialService
	dataStorageService     *datasev.DataStorageService
	dataProductService     *datasev.DataProductService
	statusService          *StatusService

	dataStagingTasks   *repository.DataStagingTaskRepository
	jobSubmissionTasks *repository.JobSubmissionTaskRepository
	monitoringTasks    *repository.JobMonitoringTaskRepository
	interactiveTasks   *repository.InteractiveCommandTaskRepository
	processWorkflows   *repository.WorkflowRepository
	taskStatuses       *repository.TaskStatusRepository
	stagingObjects     *repository.StagingObjectRepository

	executionEngine *orchestration.ExecutionEngine

	storages   *datasev.StorageOpener
	workAreas  workarea.Areas
	policy     transfer.Policy
	principals datasev.Principals
}

// NewLaunchService returns a launch service.
func NewLaunchService(
	db *gorm.DB,
	processService *ProcessService,
	batchDeploymentService *appserv.BatchDeploymentService,
	templateService *appserv.TemplateService,
	clusterService *computesev.SlurmClusterService,
	clusterConfigService *computesev.SlurmClusterConfigService,
	sshCredentialService *credentialsev.SSHCredentialService,
	dataStorageService *datasev.DataStorageService,
	dataProductService *datasev.DataProductService,
	statusService *StatusService,

	dataStagingTasks *repository.DataStagingTaskRepository,
	jobSubmissionTasks *repository.JobSubmissionTaskRepository,
	monitoringTasks *repository.JobMonitoringTaskRepository,
	interactiveTasks *repository.InteractiveCommandTaskRepository,
	processWorkflows *repository.WorkflowRepository,
	taskStatuses *repository.TaskStatusRepository,
	executionEngine *orchestration.ExecutionEngine,
	storages *datasev.StorageOpener,
	workAreas workarea.Areas,
	policy transfer.Policy,
	principals datasev.Principals,
	stagingObjects *repository.StagingObjectRepository,
) *LaunchService {
	return &LaunchService{
		db:                     db,
		processService:         processService,
		batchDeploymentService: batchDeploymentService,
		templateService:        templateService,
		clusterService:         clusterService,
		clusterConfigService:   clusterConfigService,
		sshCredentialService:   sshCredentialService,
		dataStorageService:     dataStorageService,
		dataProductService:     dataProductService,
		statusService:          statusService,
		dataStagingTasks:       dataStagingTasks,
		jobSubmissionTasks:     jobSubmissionTasks,
		monitoringTasks:        monitoringTasks,
		interactiveTasks:       interactiveTasks,
		processWorkflows:       processWorkflows,
		taskStatuses:           taskStatuses,
		executionEngine:        executionEngine,
		storages:               storages,
		workAreas:              workAreas,
		principals:             principals,
		stagingObjects:         stagingObjects,
		policy:                 policy,
	}
}

// LaunchProcess turns a submitted process into the tasks that will carry it out.
//
// Owner-scoped, like the task routes and unlike the process reads: launching acts on a
// host under the identity the run was submitted with, so it is the owner's to trigger.
// The references it walks — the cluster config, each data product — are authorised in
// turn by their own services, so a run cannot reach a config or a dataset its owner has
// no standing on either.
//
// Launching is not idempotent: it writes a task per staged file plus a submission and a
// monitoring task, so a second call would double them. A process that already carries
// tasks is refused rather than launched again.
func (s *LaunchService) LaunchProcess(ctx context.Context, processID string) (*dto.Response, error) {
	proc, err := s.processService.Get(ctx, processID)
	if err != nil {
		return nil, notFoundAs(err, "Process not found: %s", processID)
	}
	if err := s.requireOwnership(ctx, proc); err != nil {
		return nil, err
	}
	if err := s.requireNotLaunched(ctx, proc.ProcessID); err != nil {
		return nil, err
	}

	if proc.ProcessType == nil {
		return nil, fmt.Errorf("Process %s has no process type", proc.ProcessID)
	}

	if *proc.ProcessType == procmodel.ProcessTypeBatchJob {
		if err := s.launchBatchProcess(ctx, proc); err != nil {
			return nil, err
		}
	}

	return proc, nil
}

// requireOwnership allows the run's owner and platform admins. A process with no owner
// belongs to nobody, so it must not match the empty principal name.
func (s *LaunchService) requireOwnership(ctx context.Context, proc *dto.Response) error {
	principal, err := auth.RequireAuthenticated(ctx)
	if err != nil {
		return err
	}
	owned := proc.UserID != nil && *proc.UserID == principal.Name
	if !owned && !principal.Can(permission.ProcessManageAny) {
		return httpx.Forbidden("Access denied: you may only launch your own processes")
	}
	return nil
}

// ownerContext acts as the run's owner when an admin acts on someone else's run: the run
// stages with the owner's access, so its data is checked as theirs.
func (s *LaunchService) ownerContext(ctx context.Context, proc *dto.Response) (context.Context, error) {
	caller := auth.FromContext(ctx)
	if proc.UserID == nil || caller == nil || caller.Name == *proc.UserID || s.principals == nil {
		return ctx, nil
	}
	owner, err := s.principals.Principal(ctx, *proc.UserID)
	if err != nil {
		return nil, err
	}
	return auth.WithPrincipal(ctx, owner), nil
}

// requireNotLaunched reports a conflict when a process already carries the tasks a
// launch creates. It is the guard that keeps a retried request from staging every input
// twice and submitting the job twice over.
func (s *LaunchService) requireNotLaunched(ctx context.Context, processID string) error {
	staging, err := s.dataStagingTasks.FindByProcessID(ctx, processID)
	if err != nil {
		return err
	}
	submissions, err := s.jobSubmissionTasks.FindByProcessID(ctx, processID)
	if err != nil {
		return err
	}
	if len(staging)+len(submissions) > 0 {
		return httpx.Conflict("Process %s has already been launched", processID)
	}
	return nil
}

func (s *LaunchService) launchBatchProcess(ctx context.Context, process *dto.Response) error {
	// Implementation for launching a batch process goes here
	batchProcess := process.BatchProcess

	if batchProcess == nil {
		slog.Error("Process has no batch process", "processID", process.ProcessID)
		return fmt.Errorf("Process %s has no batch process", process.ProcessID)
	}

	// Each of these is optional on the record it comes from, so it is checked before it
	// is followed rather than dereferenced. A run whose deployment names no cluster, or
	// whose deployment is missing outright, cannot be launched — a conflict with the
	// state it was submitted in, not a fault in the request that asked.
	if batchProcess.DeploymentID == nil {
		return httpx.Conflict("Batch process %s names no deployment", batchProcess.BatchProcessID)
	}

	batchDeployment, err := s.batchDeploymentService.Get(ctx, *batchProcess.DeploymentID)
	if err != nil {
		return fmt.Errorf("Failed to get batch deployment %s: %v", *batchProcess.DeploymentID, err)
	}

	if batchDeployment == nil {
		return fmt.Errorf("Batch process %s has no deployment", batchProcess.BatchProcessID)
	}

	if batchDeployment.TemplateID == nil {
		return httpx.Conflict("Deployment %s names no application template", batchDeployment.DeploymentID)
	}

	template, err := s.templateService.Get(ctx, *batchDeployment.TemplateID)

	if err != nil {
		return fmt.Errorf("Failed to get template %s: %v", *batchDeployment.TemplateID, err)
	}

	if template == nil {
		return fmt.Errorf("Batch deployment %s has no template", *batchDeployment.TemplateID)
	}

	if batchDeployment.SlurmClusterID == nil {
		return httpx.Conflict("Deployment %s names no Slurm cluster, so there is nowhere to launch %s",
			batchDeployment.DeploymentID, process.ProcessID)
	}

	cluster, err := s.clusterService.Get(ctx, *batchDeployment.SlurmClusterID)
	if err != nil {
		return fmt.Errorf("Failed to get cluster %s: %v", *batchDeployment.SlurmClusterID, err)
	}

	if cluster == nil {
		return fmt.Errorf("Deployment %s has no cluster", *batchDeployment.SlurmClusterID)
	}

	clusterConfig, err := s.clusterConfigService.Get(ctx, batchProcess.SlurmClusterConfigID)
	if err != nil {
		return fmt.Errorf("Failed to get cluster config %s: %v", batchProcess.SlurmClusterConfigID, err)
	}

	if clusterConfig == nil {
		return fmt.Errorf("Batch process %s has no cluster config", batchProcess.SlurmClusterConfigID)
	}

	if err := computesev.RequireEnabled(clusterConfig.SlurmClusterConfigID, clusterConfig.Disabled); err != nil {
		return err
	}

	workRoot := batchProcess.BaseWorkDir
	if workRoot == nil || strings.TrimSpace(*workRoot) == "" {
		workRoot = &clusterConfig.WorkRoot
	}
	if workRoot == nil || strings.TrimSpace(*workRoot) == "" {
		return fmt.Errorf("Batch process %s has no base work dir", batchProcess.BatchProcessID)
	}

	// The directory this run works in. The per-process segment is what keeps two runs
	// sharing a work root from writing over each other's staged inputs, and it is the
	// same directory the submission task is carried out in.
	workingDir := path.Join(path.Clean(strings.TrimSpace(*workRoot)), process.ProcessID)

	dataCtx, err := s.ownerContext(ctx, process)
	if err != nil {
		return err
	}
	if err := s.requireWritableOutputs(dataCtx, process.ProcessID, batchProcess); err != nil {
		return err
	}

	planner, err := s.newStagingPlanner(ctx, process, clusterConfig.SlurmClusterConfigID, workingDir)
	if err != nil {
		return err
	}
	defer planner.close()

	if err := s.createInputStagingTasks(dataCtx, planner, batchProcess, template); err != nil {
		return err
	}

	if err := s.createOutputStagingTasks(dataCtx, planner, batchProcess, template); err != nil {
		return err
	}

	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		for _, m := range planner.inPlaceMappings {
			if err := tx.Create(m.product).Error; err != nil {
				return err
			}
			if err := tx.Model(&procmodel.TemplateOutputMapping{}).
				Where("template_output_mapping_id = ?", m.mappingID).
				Update("value", m.product.ID).Error; err != nil {
				return err
			}
		}
		staging := s.dataStagingTasks.WithTx(tx)
		for _, task := range planner.tasks {
			if err := staging.Save(ctx, task); err != nil {
				return err
			}
		}
		if err := s.createJobSubmissionTask(ctx, tx, process.ProcessID, workingDir); err != nil {
			return err
		}
		if err := s.createJobMonitoringTask(ctx, tx, process.ProcessID); err != nil {
			return err
		}
		// Recorded first, so it cannot overwrite the FAILED of a workflow that already ended.
		_, err := s.statusService.RecordTx(ctx, tx, process.ProcessID, procmodel.ProcessStatusTypeSubmitted, nil)
		return err
	}); err != nil {
		return err
	}

	slog.Info("Created tasks for process. Now launching those", "processId", process.ProcessID)
	workflowId := uuid.NewString()
	submission := procmodel.ProcessWorkflowTypeBatchJobSubmission
	if err := s.executionEngine.LaunchWorkflow(ctx, workflowId, process.ProcessID, submission); err != nil {
		slog.Error("Failed to launch batch job submission", "processId", process.ProcessID, "error", err)
		// Recorded FAILED so the run can be retried.
		if _, recErr := s.processWorkflows.Record(ctx, process.ProcessID, workflowId, submission,
			procmodel.ProcessWorkflowStatusTypeFailed); recErr != nil {
			slog.Error("Failed to record process workflow", "processId", process.ProcessID, "workflowId", workflowId, "error", recErr)
		}
		s.recordStartFailed(ctx, process.ProcessID)
		return err
	}

	slog.Info("Launched batch job submission", "processId", process.ProcessID, "workflowId", workflowId)
	return nil
}

// recordStartFailed marks a process FAILED when its workflow could not be started.
func (s *LaunchService) recordStartFailed(ctx context.Context, processID string) {
	if _, err := s.statusService.Record(ctx, processID, procmodel.ProcessStatusTypeFailed,
		ptr.To("The workflow could not be started")); err != nil {
		slog.Error("Failed to record process status", "processId", processID, "error", err)
	}
}

func (s *LaunchService) createJobMonitoringTask(ctx context.Context, tx *gorm.DB, processId string) error {

	jobMonitoringRetryCount := 10
	jobMonitoringTaskOrder := 3
	jobMonitoringFailureAction := procmodel.OnFailureActionRetry
	jobMonitoring := &procmodel.JobMonitoringTask{
		ProcessID:  &processId,
		OnFailure:  &jobMonitoringFailureAction,
		RetryCount: &jobMonitoringRetryCount,
		TaskOrder:  &jobMonitoringTaskOrder,
	}
	if err := s.monitoringTasks.WithTx(tx).Save(ctx, jobMonitoring); err != nil {
		return err
	}
	return nil
}

func (s *LaunchService) createJobSubmissionTask(ctx context.Context, tx *gorm.DB, processId string, workingDir string) error {

	jobSubmissionFailureAction := procmodel.OnFailureActionExit
	jobSubmissionRetryCount := 1
	jobSubmissionTaskOrder := 1
	jobSubmission := &procmodel.JobSubmissionTask{
		ProcessID:  &processId,
		WorkingDir: &workingDir,
		OnFailure:  &jobSubmissionFailureAction,
		RetryCount: &jobSubmissionRetryCount,
		TaskOrder:  &jobSubmissionTaskOrder,
	}

	if err := s.jobSubmissionTasks.WithTx(tx).Save(ctx, jobSubmission); err != nil {
		return err
	}
	return nil
}

func (s *LaunchService) createOutputStagingTasks(ctx context.Context, planner *stagingPlanner,
	batchProcess *processdto.BatchProcessResponse, template *appdto.TemplateResponse) error {
	for _, output := range batchProcess.OutputMappings {
		tempOutput := findTemplateOutput(template, output.TemplateOutputID)
		if tempOutput == nil {
			return fmt.Errorf("Output mapping %s has no template output", output.TemplateOutputMappingID)
		}
		if tempOutput.OutputType == nil {
			return fmt.Errorf("Output mapping %s has no output type", output.TemplateOutputMappingID)
		}
		name := tempOutput.OutputName
		if !procmodel.ValidStagingName(name) {
			return httpx.Conflict("Output %q cannot be a path inside the work directory", name)
		}
		// A blank output mapping collects nothing, like an output left unmapped.
		value := output.Value
		if value == nil || *value == "" {
			continue
		}
		mappingID := output.TemplateOutputMappingID

		switch *tempOutput.OutputType {
		case appmod.TemplateOutputTypeFile:
			computePath := procmodel.StagedFilePath(planner.workDir, name)
			if *value == procmodel.TrackInPlace {
				productID, err := s.registerInPlaceProduct(ctx, planner, mappingID, name, computePath)
				if err != nil {
					return err
				}
				if err := planner.inPlace(ctx, mappingID, productID, computePath); err != nil {
					return err
				}
				continue
			}
			product, err := s.stagingProduct(ctx, *value, true)
			if err != nil {
				return err
			}
			if err := planner.stage(ctx, procmodel.StageOut, mappingID, product, *product.Path, computePath, false); err != nil {
				return err
			}

		case appmod.TemplateOutputTypeDirectory, appmod.TemplateOutputTypeFileList:
			if *value == procmodel.TrackInPlace {
				return httpx.Conflict("Only a FILE output can be tracked in place (output %q is %s)", name, *tempOutput.OutputType)
			}
			// A FILE_LIST output is collected into one directory product.
			product, err := s.stagingProduct(ctx, *value, false)
			if err != nil {
				return err
			}
			if err := planner.stage(ctx, procmodel.StageOut, mappingID, product, dirOf(*product.Path),
				procmodel.StagedDirPath(planner.workDir, name), true); err != nil {
				return err
			}
		}
	}
	return nil
}

// registerInPlaceProduct registers a product at the path the job writes an output to and
// points the mapping at it.
func (s *LaunchService) registerInPlaceProduct(_ context.Context, planner *stagingPlanner, mappingID, name, computePath string) (string, error) {
	status := datamodel.ProvisionStatusRegistered
	product := &datamodel.DataProduct{
		ID:              uuid.NewString(),
		DataName:        &name,
		IsFile:          true,
		Path:            &computePath,
		ProvisionStatus: &status,
		OwnerID:         planner.ownerID,
		DataStorageID:   &planner.configID,
		ComputeConfigID: &planner.configID,
		DataStorageType: datamodel.DataStorageTypeHPC,
		CreatedAt:       time.Now().UnixMilli(),
	}
	planner.inPlaceMappings = append(planner.inPlaceMappings, inPlaceMapping{mappingID: mappingID, product: product})
	return product.ID, nil
}

func (s *LaunchService) createInputStagingTasks(ctx context.Context, planner *stagingPlanner,
	batchProcess *processdto.BatchProcessResponse, template *appdto.TemplateResponse) error {
	for _, input := range batchProcess.InputMappings {
		tempInput := findTemplateInput(template, input.TemplateInputID)
		if tempInput == nil {
			return fmt.Errorf("Input mapping %s has no template input", input.TemplateInputMappingID)
		}
		if tempInput.InputType == nil {
			return fmt.Errorf("Input mapping %s has no input type", input.TemplateInputMappingID)
		}
		typ := *tempInput.InputType
		if typ != appmod.TemplateInputTypeFile && typ != appmod.TemplateInputTypeFileList && typ != appmod.TemplateInputTypeDirectory {
			continue
		}
		name := tempInput.InputName
		if !procmodel.ValidStagingName(name) {
			return httpx.Conflict("Input %q cannot be a path inside the work directory", name)
		}
		// A blank optional input is not staged; the job sees it unset.
		if input.Value == nil || *input.Value == "" {
			if !tempInput.Required {
				continue
			}
			return httpx.Conflict("Input %q is required and has no value", name)
		}
		mappingID := input.TemplateInputMappingID

		switch typ {
		case appmod.TemplateInputTypeFile:
			product, err := s.stagingProduct(ctx, *input.Value, true)
			if err != nil {
				return err
			}
			if err := planner.stage(ctx, procmodel.StageIn, mappingID, product, *product.Path,
				procmodel.StagedFilePath(planner.workDir, name), false); err != nil {
				return err
			}

		case appmod.TemplateInputTypeDirectory:
			product, err := s.stagingProduct(ctx, *input.Value, false)
			if err != nil {
				return err
			}
			if err := planner.stage(ctx, procmodel.StageIn, mappingID, product, dirOf(*product.Path),
				procmodel.StagedDirPath(planner.workDir, name), true); err != nil {
				return err
			}

		case appmod.TemplateInputTypeFileList:
			ids, err := listValue(*input.Value)
			if err != nil {
				return httpx.Conflict("Input %q: %v", name, err)
			}
			for i, id := range ids {
				product, err := s.stagingProduct(ctx, id, true)
				if err != nil {
					return err
				}
				if err := planner.stage(ctx, procmodel.StageIn, mappingID, product, *product.Path,
					procmodel.StagedListItemPath(planner.workDir, name, i, *product.Path), false); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// stagingProduct loads a product a run maps, through the product service so the caller's
// standing on it is checked, and requires it to be a file or a directory as the mapping needs.
func (s *LaunchService) stagingProduct(ctx context.Context, id string, wantFile bool) (*datadto.DataProductResponse, error) {
	product, err := s.dataProductService.Get(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("Failed to find data product %s: %w", id, err)
	}
	if product.IsFile != wantFile {
		kind := "directory"
		if wantFile {
			kind = "file"
		}
		return nil, httpx.Conflict("Data product %s is not a %s data product", id, kind)
	}
	if product.Path == nil || *product.Path == "" || product.DataStorageID == nil {
		return nil, httpx.Conflict("Data product %s names no storage or path to stage", id)
	}
	return product, nil
}

// requireWritableOutputs refuses, before any task is saved, an output product the caller cannot write.
func (s *LaunchService) requireWritableOutputs(ctx context.Context, processID string, batchProcess *processdto.BatchProcessResponse) error {
	for _, output := range batchProcess.OutputMappings {
		if output.Value == nil || *output.Value == "" || *output.Value == procmodel.TrackInPlace {
			continue
		}
		if err := s.requireWritableOutput(ctx, processID, *output.Value); err != nil {
			return err
		}
	}
	return nil
}

// requireWritableOutput refuses an output product the caller holds below WRITE, whose
// storage neither the caller nor the product's owner may write, or that another live run
// is still producing in place.
func (s *LaunchService) requireWritableOutput(ctx context.Context, processID, productID string) error {
	product, err := s.dataProductService.Get(ctx, productID)
	if err != nil {
		return fmt.Errorf("Failed to find data product %s: %w", productID, err)
	}
	if err := requireWrite(product); err != nil {
		return err
	}
	if product.DataStorageType == datamodel.DataStorageTypeHPC && s.stagingObjects != nil {
		n, err := s.stagingObjects.CountLiveInPlace(ctx, productID, processID)
		if err != nil {
			return err
		}
		if n > 0 {
			return httpx.Conflict("Data product %s is still being produced by a run that has not finished; launch once that run has finished", productID)
		}
	}
	return s.dataProductService.RequireContentWritable(ctx, productID)
}

// requireWrite refuses a product held below WRITE: an output overwrites its bytes and verified fields.
func requireWrite(product *datadto.DataProductResponse) error {
	if product.Permission == nil || *product.Permission != string(sharingmodel.AccessPermissionWrite) {
		return httpx.Forbidden("Access denied: data product %s is not shared with you for WRITE", product.DataID)
	}
	return nil
}

// listValue reads a FILE_LIST mapping value: {"values": [...]} or a JSON array.
func listValue(raw string) ([]string, error) {
	var doc struct {
		Values []string `json:"values"`
	}
	text := strings.TrimSpace(raw)
	if strings.HasPrefix(text, "[") {
		if err := json.Unmarshal([]byte(text), &doc.Values); err != nil {
			return nil, fmt.Errorf("value is not a list of data product ids")
		}
	} else if err := json.Unmarshal([]byte(text), &doc); err != nil {
		return nil, fmt.Errorf(`value is not {"values": [data product ids]}`)
	}
	if len(doc.Values) == 0 {
		return nil, fmt.Errorf("value lists no data products")
	}
	return doc.Values, nil
}

func dirOf(p string) string {
	if strings.HasSuffix(p, "/") {
		return p
	}
	return p + "/"
}

func findTemplateInput(template *appdto.TemplateResponse, inputID string) *appdto.TemplateInputDTO {
	for _, input := range template.Inputs {
		if input.InputID == inputID {
			return &input
		}
	}
	return nil
}

func findTemplateOutput(template *appdto.TemplateResponse, outputID string) *appdto.TemplateOutputDTO {
	for _, output := range template.Outputs {
		if output.OutputID == outputID {
			return &output
		}
	}
	return nil
}
