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

// Package app assembles the object graph every entry point shares.
//
// Construction is explicit rather than reflective: every repository and service is
// built here, so the dependency graph the Java service expressed through component
// scanning is readable in one place. What this package adds over doing it inside the
// HTTP handler is a second caller — the workflow worker needs the same services the
// controllers do, and neither should be reaching for a package-level singleton to find
// them. The graph is built once per database and handed to whoever needs it.
package app

import (
	"gorm.io/gorm"

	"github.com/apache/airavata/internal/config"
	"github.com/apache/airavata/internal/link"

	applicationrepo "github.com/apache/airavata/api/application/repository"
	applicationsvc "github.com/apache/airavata/api/application/service"
	auditrepo "github.com/apache/airavata/api/audit/repository"
	auditsvc "github.com/apache/airavata/api/audit/service"
	computerepo "github.com/apache/airavata/api/compute/repository"
	computesvc "github.com/apache/airavata/api/compute/service"
	credentialsrepo "github.com/apache/airavata/api/credentials/repository"
	credentialssvc "github.com/apache/airavata/api/credentials/service"
	datarepo "github.com/apache/airavata/api/data/repository"
	datasvc "github.com/apache/airavata/api/data/service"
	iamrepo "github.com/apache/airavata/api/iam/repository"
	iamsvc "github.com/apache/airavata/api/iam/service"
	processmodel "github.com/apache/airavata/api/process/model"
	processrepo "github.com/apache/airavata/api/process/repository"
	processsvc "github.com/apache/airavata/api/process/service"
	sharingrepo "github.com/apache/airavata/api/sharing/repository"
	sharingsvc "github.com/apache/airavata/api/sharing/service"
	orchestration "github.com/apache/airavata/internal/orchestration"
	"github.com/apache/airavata/internal/orchestration/execution"
	datatasks "github.com/apache/airavata/internal/orchestration/tasks/data"
	"github.com/apache/airavata/internal/orchestration/workarea"
	"github.com/apache/airavata/internal/ssh"
	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/objectstore"
	"github.com/apache/airavata/internal/storage/sshfs"
	"github.com/apache/airavata/internal/storage/transfer"
	"github.com/cschleiden/go-workflows/backend"
)

// Services is every service the application exposes, built over one database.
//
// The fields are exported and named after what they manage rather than after their
// types, so a caller reads Svcs.Process, not a type assertion out of a container.
type Services struct {
	// Config and DB are carried so a caller that needs to open a transaction of its
	// own — or read what it was configured with — does not have to be handed them
	// separately alongside this struct.
	Config config.Config
	DB     *gorm.DB

	// Permissions resolves roles to the permissions they grant. The HTTP middleware
	// resolves each caller through it, and whatever changes role_permissions calls
	// Invalidate on it so the change takes effect at once.
	Permissions *iamrepo.PermissionResolver

	// Audit log.
	Audit *auditsvc.EventService

	// IAM.
	User        *iamsvc.UserService
	Group       *iamsvc.GroupService
	GroupMember *iamsvc.GroupMemberService
	// ServiceAccount administers non-human users and their expiring tokens.
	ServiceAccount *iamsvc.ServiceAccountService
	// Permission lists the permissions that exist.
	Permission *iamsvc.PermissionService

	// Credentials.
	SSHCredential   *credentialssvc.SSHCredentialService
	InteractiveAuth *credentialssvc.InteractiveAuthService
	Credential      *credentialssvc.CredentialService
	// CredentialAccess opens credential secrets for storage drivers. Internal only.
	CredentialAccess *credentialssvc.Access

	// Compute.
	SlurmCluster              *computesvc.SlurmClusterService
	ClusterPartition          *computesvc.ClusterPartitionService
	SlurmClusterConfig        *computesvc.SlurmClusterConfigService
	SlurmClusterConfigSharing *sharingsvc.Service
	ClusterDiscovery          *computesvc.ClusterDiscoveryService

	// Application catalogue.
	Template        *applicationsvc.TemplateService
	BatchDeployment *applicationsvc.BatchDeploymentService

	// Data.
	DataStorage                 *datasvc.DataStorageService
	DataStorageSharing          *sharingsvc.Service
	SCPDataStorageSharing       *sharingsvc.Service
	DataProduct                 *datasvc.DataProductService
	DataProductSharing          *sharingsvc.Service
	DataTransfer                *datasvc.DataTransferService
	VirtualDataDirectory        *datasvc.VirtualDataDirectoryService
	VirtualDataFile             *datasvc.VirtualDataFileService
	VirtualDataDirectorySharing *sharingsvc.Service

	// Processes. There is no batch process service: a batch process is a section of
	// the process that owns it, written and read through ProcessService.
	Process                *processsvc.ProcessService
	ProcessStatus          *processsvc.StatusService
	TaskStatus             *processsvc.TaskStatusService
	ProcessWorkflow        *processsvc.WorkflowService
	DataStagingTask        *processsvc.DataStagingTaskService
	JobSubmissionTask      *processsvc.JobSubmissionTaskService
	JobMonitoringTask      *processsvc.JobMonitoringTaskService
	InteractiveCommandTask *processsvc.InteractiveCommandTaskService

	// Launch is a higher-level service that orchestrates the other services to submit
	// a process and its tasks, and to monitor the job until it completes.
	Launch *processsvc.LaunchService
	Link   *processsvc.LinkService

	ExecutionEngine *orchestration.ExecutionEngine
}

type Repositories struct {
	AuditEvents             *auditrepo.EventRepository
	Users                   *iamrepo.UserRepository
	Groups                  *iamrepo.GroupRepository
	GroupMembers            *iamrepo.GroupMemberRepository
	ServiceAccounts         *iamrepo.ServiceAccountRepository
	SSHCredentials          *credentialsrepo.SSHCredentialRepository
	Credentials             *credentialsrepo.CredentialRepository
	SlurmClusters           *computerepo.SlurmClusterRepository
	ClusterPartitions       *computerepo.ClusterPartitionRepository
	SlurmClusterConfigs     *computerepo.SlurmClusterConfigRepository
	Templates               *applicationrepo.TemplateRepository
	BatchDeployments        *applicationrepo.BatchDeploymentRepository
	DataStorages            *datarepo.DataStorageRepository
	DataProducts            *datarepo.DataProductRepository
	VirtualDataDirectories  *datarepo.VirtualDataDirectoryRepository
	VirtualDataFiles        *datarepo.VirtualDataFileRepository
	Shares                  *sharingrepo.Repository
	Processes               *processrepo.ProcessRepository
	Statuses                *processrepo.StatusRepository
	TaskStatuses            *processrepo.TaskStatusRepository
	ProcessWorkflows        *processrepo.WorkflowRepository
	BatchJobStatuses        *processrepo.BatchJobStatusRepository
	DataStagingTasks        *processrepo.DataStagingTaskRepository
	JobSubmissionTasks      *processrepo.JobSubmissionTaskRepository
	JobMonitoringTasks      *processrepo.JobMonitoringTaskRepository
	InteractiveCommandTasks *processrepo.InteractiveCommandTaskRepository
	Links                   *processrepo.LinkRepository
}

func NewRepositories(db *gorm.DB) *Repositories {
	return &Repositories{
		Users:                   iamrepo.NewUserRepository(db),
		Groups:                  iamrepo.NewGroupRepository(db),
		GroupMembers:            iamrepo.NewGroupMemberRepository(db),
		ServiceAccounts:         iamrepo.NewServiceAccountRepository(db),
		AuditEvents:             auditrepo.NewEventRepository(db),
		SSHCredentials:          credentialsrepo.NewSSHCredentialRepository(db),
		Credentials:             credentialsrepo.NewCredentialRepository(db),
		SlurmClusters:           computerepo.NewSlurmClusterRepository(db),
		ClusterPartitions:       computerepo.NewClusterPartitionRepository(db),
		SlurmClusterConfigs:     computerepo.NewSlurmClusterConfigRepository(db),
		Templates:               applicationrepo.NewTemplateRepository(db),
		BatchDeployments:        applicationrepo.NewBatchDeploymentRepository(db),
		DataStorages:            datarepo.NewDataStorageRepository(db),
		DataProducts:            datarepo.NewDataProductRepository(db),
		VirtualDataDirectories:  datarepo.NewVirtualDataDirectoryRepository(db),
		VirtualDataFiles:        datarepo.NewVirtualDataFileRepository(db),
		Shares:                  sharingrepo.NewRepository(db),
		Processes:               processrepo.NewProcessRepository(db),
		Statuses:                processrepo.NewStatusRepository(db),
		TaskStatuses:            processrepo.NewTaskStatusRepository(db),
		ProcessWorkflows:        processrepo.NewWorkflowRepository(db),
		BatchJobStatuses:        processrepo.NewBatchJobStatusRepository(db),
		DataStagingTasks:        processrepo.NewDataStagingTaskRepository(db),
		JobSubmissionTasks:      processrepo.NewJobSubmissionTaskRepository(db),
		JobMonitoringTasks:      processrepo.NewJobMonitoringTaskRepository(db),
		InteractiveCommandTasks: processrepo.NewInteractiveCommandTaskRepository(db),
		Links:                   processrepo.NewLinkRepository(db),
	}
}

// New builds every service over db.
//
// The repositories stay local: they are an implementation detail of the services above
// them, and nothing outside this function has ever wanted one directly.
func NewServices(cfg config.Config, db *gorm.DB, repos *Repositories, workflowBackend backend.Backend) *Services {
	// Built first: the service account service tells it when a grant changes.
	permissions := iamrepo.NewPermissionResolver(db, iamrepo.DefaultPermissionTTL)

	// Repositories.
	users := repos.Users
	groups := repos.Groups
	groupMembers := repos.GroupMembers
	sshCredentials := repos.SSHCredentials
	clusters := repos.SlurmClusters
	partitions := repos.ClusterPartitions
	clusterConfigs := repos.SlurmClusterConfigs
	templates := repos.Templates
	deployments := repos.BatchDeployments
	storages := repos.DataStorages
	shares := repos.Shares
	products := repos.DataProducts
	virtualDirs := repos.VirtualDataDirectories
	virtualFiles := repos.VirtualDataFiles
	processes := repos.Processes
	statuses := repos.Statuses
	stagingTasks := repos.DataStagingTasks
	submissionTasks := repos.JobSubmissionTasks
	monitoringTasks := repos.JobMonitoringTasks
	commandTasks := repos.InteractiveCommandTasks
	batchStatus := repos.BatchJobStatuses
	processWorkflows := repos.ProcessWorkflows

	statusSvc := processsvc.NewStatusService(db, statuses, processes)
	processWorkflowSvc := processsvc.NewWorkflowService(db, processWorkflows, processes)
	configAccess := computesvc.NewConfigAccess(clusterConfigs, shares, groupMembers)
	keyAccess := credentialssvc.NewKeyAccess(sshCredentials)
	// The one place secrets are stored and read; a future secrets provider replaces it here.
	secretSource := credentialssvc.DBSecretSource{}
	credentialAccess := credentialssvc.NewAccess(repos.Credentials, secretSource)
	processSvs := processsvc.NewProcessService(db, processes, deployments, configAccess, users, statusSvc)
	batchDeploymentSvc := applicationsvc.NewBatchDeploymentService(db, deployments, templates, clusters)
	templateSvc := applicationsvc.NewTemplateService(db, templates, deployments)
	slurmClusterSvc := computesvc.NewSlurmClusterService(db, clusters, partitions, clusterConfigs)
	slurmClusterConfigSvc := computesvc.NewSlurmClusterConfigService(db, clusterConfigs, shares, clusters, keyAccess, users, groupMembers)
	slurmClusterConfigSharingSvc := computesvc.NewSlurmClusterConfigSharingService(db, clusterConfigs, shares, groups, users, groupMembers)
	clusterPartitionSvc := computesvc.NewClusterPartitionService(db, partitions, clusters)
	stagingObjects := processrepo.NewStagingObjectRepository(db)
	dataStorageSharingSvc := datasvc.NewDataStorageSharingService(db, storages, shares, groups, users, groupMembers)
	scpDataStorageSharingSvc := datasvc.NewSCPDataStorageSharingService(db, storages, shares, groups, users, groupMembers)
	sshContext := ssh.NewGlobalSSHContext()

	// Every storage driver this server supports, in one place.
	storageRegistry := storage.NewRegistry(sshfs.SCP(sshContext), objectstore.S3With(objectstore.S3Options{
		WriteBudget:        cfg.Transfer.S3WriteBufferBytes,
		MultipartThreshold: cfg.Transfer.S3MultipartThresholdBytes,
		PartSize:           cfg.Transfer.S3PartBytes,
		PartConcurrency:    cfg.Transfer.S3PartConcurrency,
	}))

	principals := iamrepo.NewPrincipalLoader(db, permissions)
	dataProductSvc := datasvc.NewDataProductService(db, products, shares, storages, users, groupMembers, storageRegistry, principals, stagingObjects)
	dataProductSharingSvc := datasvc.NewDataProductSharingService(db, products, shares, groups, users, groupMembers)
	transferEngine := transfer.NewEngine(transferLimits(cfg.Transfer))
	slurmWorkArea := workarea.NewSlurm(clusterConfigs, storageRegistry)
	workAreas := workarea.Areas{processmodel.ProcessTypeBatchJob: slurmWorkArea}
	storageOpener := datasvc.NewStorageOpener(storageRegistry, storages, credentialAccess, slurmWorkArea)
	dataStorageSvc := datasvc.NewDataStorageService(db, storages, shares, storageRegistry, keyAccess, credentialAccess, storageOpener, products, users, groupMembers, stagingObjects)
	// Validated when the configuration was loaded.
	transferPolicy, _ := transfer.ParsePolicy(cfg.Transfer.Strategies)

	dataTransferSvc := datasvc.NewDataTransferService(db, products, storages, shares, groupMembers, principals, storageOpener, transferEngine, cfg.Transfer.UploadMaxBytes)
	virtualDataDirectorySvc := datasvc.NewVirtualDataDirectoryService(db, virtualDirs, virtualFiles, shares, products, users, groupMembers)
	virtualDataFileSvc := datasvc.NewVirtualDataFileService(db, virtualDirs, virtualFiles, shares, products, groupMembers)
	virtualDataDirectorySharingSvc := datasvc.NewVirtualDataDirectorySharingService(db, virtualDirs, shares, groups, users, groupMembers)
	sshCredentialSvc := credentialssvc.NewSSHCredentialService(sshCredentials, users, clusterConfigs, storages)

	linkSvc := processsvc.NewLinkService(repos.Links, processes, link.NewRegistry(), cfg.PublicURL)

	dataTasks := datatasks.New(processes, stagingTasks, stagingObjects, products, storageOpener,
		datasvc.NewProductRemover(db, products, shares), workAreas, transferEngine, execution.NewTaskTracker(repos.TaskStatuses))
	executionEngine := orchestration.NewExecutionEngine(stagingTasks, submissionTasks,
		monitoringTasks, dataTasks, clusterConfigs, processes, deployments, templates, batchStatus, statuses, repos.TaskStatuses, processWorkflows, workflowBackend, sshContext, linkSvc)
	executionEngine.StartEngine()

	return &Services{
		Config: cfg,
		DB:     db,

		Permissions: permissions,

		Audit: auditsvc.NewEventService(repos.AuditEvents),

		User:        iamsvc.NewUserService(db, users),
		Group:       iamsvc.NewGroupService(db, groups, groupMembers, users, shares),
		GroupMember: iamsvc.NewGroupMemberService(db, groups, groupMembers, users),
		// A deleted service account takes the shares granted to it along, hence the
		// sharing repository.
		ServiceAccount: iamsvc.NewServiceAccountService(db, repos.ServiceAccounts, users, shares, permissions),
		Permission:     iamsvc.NewPermissionService(),

		// A key is deleted only when nothing presents it, and what can present one
		// lives in other verticals — hence both repositories here.
		SSHCredential:    sshCredentialSvc,
		InteractiveAuth:  credentialssvc.NewInteractiveAuthService(sshContext),
		Credential:       credentialssvc.NewCredentialService(repos.Credentials, secretSource, users, storages),
		CredentialAccess: credentialAccess,

		SlurmCluster:              slurmClusterSvc,
		ClusterPartition:          clusterPartitionSvc,
		SlurmClusterConfig:        slurmClusterConfigSvc,
		SlurmClusterConfigSharing: slurmClusterConfigSharingSvc,
		ClusterDiscovery:          computesvc.NewClusterDiscoveryService(keyAccess, configAccess, sshContext),

		Template:        templateSvc,
		BatchDeployment: batchDeploymentSvc,

		DataStorage:           dataStorageSvc,
		DataStorageSharing:    dataStorageSharingSvc,
		SCPDataStorageSharing: scpDataStorageSharingSvc,
		DataProduct:           dataProductSvc,
		DataProductSharing:    dataProductSharingSvc,
		DataTransfer:          dataTransferSvc,

		VirtualDataDirectory:        virtualDataDirectorySvc,
		VirtualDataFile:             virtualDataFileSvc,
		VirtualDataDirectorySharing: virtualDataDirectorySharingSvc,

		Process:                processSvs,
		ProcessStatus:          statusSvc,
		TaskStatus:             processsvc.NewTaskStatusService(repos.TaskStatuses, processes),
		ProcessWorkflow:        processWorkflowSvc,
		DataStagingTask:        processsvc.NewDataStagingTaskService(db, stagingTasks, processes, dataStorageSvc),
		JobSubmissionTask:      processsvc.NewJobSubmissionTaskService(db, submissionTasks, processes),
		JobMonitoringTask:      processsvc.NewJobMonitoringTaskService(db, monitoringTasks, processes),
		InteractiveCommandTask: processsvc.NewInteractiveCommandTaskService(db, commandTasks, processes),

		Launch: processsvc.NewLaunchService(db, processSvs, batchDeploymentSvc,
			templateSvc, slurmClusterSvc, slurmClusterConfigSvc,
			sshCredentialSvc, dataStorageSvc, dataProductSvc, statusSvc, stagingTasks, submissionTasks,
			monitoringTasks, commandTasks, processWorkflows, repos.TaskStatuses, executionEngine,
			storageOpener, workAreas, transferPolicy, principals, stagingObjects),

		Link: linkSvc,

		ExecutionEngine: executionEngine,
	}
}

// transferLimits maps the configuration onto the copy engine's limits.
func transferLimits(c config.TransferConfig) transfer.Limits {
	return transfer.Limits{
		MaxBytes:          c.RelayMaxBytes,
		MaxTransfers:      c.RelayMaxTransfers,
		MaxStreams:        c.RelayMaxStreams,
		MaxBytesPerSecond: c.RelayMaxBytesPerSecond,
		SpoolDir:          c.RelaySpoolDir,
		SpoolMaxBytes:     c.RelaySpoolMaxBytes,
		Readback:          c.Readback,
		RequireChecksum:   c.RequireChecksum,
	}
}
