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

	"github.com/apache/airavata/internal/httpx"
	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/transfer"

	datadto "github.com/apache/airavata/api/data/dto"
	datamodel "github.com/apache/airavata/api/data/model"
	datasvc "github.com/apache/airavata/api/data/service"
	"github.com/apache/airavata/api/process/dto"
	procmodel "github.com/apache/airavata/api/process/model"
)

// workAreaKind is the planner's kind for a run's work area; it never matches a storage
// kind, so nothing is planned as a provider-side copy into a work directory.
const workAreaKind storage.Kind = "WORK_AREA"

type inPlaceMapping struct {
	mappingID string
	product   *datamodel.DataProduct
}

// stagingPlanner creates one launch's staging tasks: one per (mapping, product), each
// with the strategy the planner picked recorded on it.
type stagingPlanner struct {
	svc             *LaunchService
	processID       string
	ownerID         *string
	actor           string
	configID        string
	workDir         string
	work            storage.Store
	opened          map[string]*datasvc.Opened
	tasks           []*procmodel.DataStagingTask
	inPlaceMappings []inPlaceMapping
}

func (s *LaunchService) newStagingPlanner(ctx context.Context, process *dto.Response, configID, workDir string) (*stagingPlanner, error) {
	proc := &procmodel.Process{
		ID:           process.ProcessID,
		OwnerID:      process.UserID,
		ProcessType:  process.ProcessType,
		BatchProcess: &procmodel.BatchJobProcess{SlurmClusterConfigID: configID},
	}
	area, err := s.workAreas.For(proc)
	if err != nil {
		return nil, err
	}
	work, err := area.Store(ctx, proc)
	if err != nil {
		return nil, datasvc.StorageError(err, "Could not open the work area of process %s", process.ProcessID)
	}
	actor := ""
	if process.UserID != nil {
		actor = *process.UserID
	}
	return &stagingPlanner{
		svc: s, processID: process.ProcessID, ownerID: process.UserID, actor: actor,
		configID: configID, workDir: workDir, work: work, opened: map[string]*datasvc.Opened{},
	}, nil
}

func (p *stagingPlanner) close() {
	p.work.Close()
	for _, o := range p.opened {
		o.Store.Close()
	}
}

func (p *stagingPlanner) open(ctx context.Context, typ datamodel.DataStorageType, id string) (*datasvc.Opened, error) {
	key := string(typ) + ":" + id
	if o, ok := p.opened[key]; ok {
		return o, nil
	}
	o, err := p.svc.storages.OpenLocation(ctx, typ, id, p.actor)
	if err != nil {
		return nil, err
	}
	p.opened[key] = o
	return o, nil
}

func location(typ datamodel.DataStorageType, id, path string) string {
	return string(typ) + ":" + id + ":" + path
}

// stage plans and records one task moving product between its storage and the work area.
func (p *stagingPlanner) stage(ctx context.Context, dir procmodel.StagingDirection, mappingID string,
	product *datadto.DataProductResponse, storagePath, computePath string, isDir bool) error {
	typ, storageID := product.DataStorageType, *product.DataStorageID
	opened, err := p.open(ctx, typ, storageID)
	if err != nil {
		return err
	}
	storageSide := transfer.Endpoint{Kind: opened.Kind, Store: opened.Store, Location: location(typ, storageID, storagePath)}
	workSide := transfer.Endpoint{Kind: workAreaKind, Store: p.work, Location: location(datamodel.DataStorageTypeHPC, p.configID, computePath)}
	src, dst := storageSide, workSide
	if dir == procmodel.StageOut {
		src, dst = workSide, storageSide
	}
	strategy, err := transfer.Plan(src, dst, p.svc.policy)
	if err != nil {
		return httpx.Conflict("Cannot stage data product %s: %v", product.DataID, err)
	}

	planned := procmodel.TransferStrategy(strategy)
	productID, uri := product.DataID, opened.URI(storagePath)
	task := p.newTask(dir)
	task.MappingID, task.DataProductID = &mappingID, &productID
	task.StoragePath, task.ComputePath, task.IsDirectory = &storagePath, &computePath, isDir
	task.Strategy = &planned
	if uri != "" {
		task.StorageURI = &uri
	}
	// The storage foreign key names data storages only; a product tracked in place on a
	// cluster is reached through the previous columns, which name its cluster config.
	if typ != datamodel.DataStorageTypeHPC {
		task.DataStorageID = &storageID
	}
	p.writeLegacy(task, dir, typ, storageID, storagePath, computePath)
	p.tasks = append(p.tasks, task)
	return nil
}

// inPlace records the task that checks an output tracked in place was produced.
func (p *stagingPlanner) inPlace(ctx context.Context, mappingID, productID, computePath string) error {
	strategy, err := transfer.Plan(
		transfer.Endpoint{Kind: workAreaKind, Store: p.work, Location: location(datamodel.DataStorageTypeHPC, p.configID, computePath)},
		transfer.Endpoint{Kind: workAreaKind, Store: p.work, Location: location(datamodel.DataStorageTypeHPC, p.configID, computePath)},
		p.svc.policy)
	if err != nil {
		return httpx.Conflict("Cannot track output %s in place: %v", mappingID, err)
	}
	planned := procmodel.TransferStrategy(strategy)
	task := p.newTask(procmodel.StageOut)
	task.MappingID, task.DataProductID = &mappingID, &productID
	task.StoragePath, task.ComputePath, task.Strategy = &computePath, &computePath, &planned
	p.writeLegacy(task, procmodel.StageOut, datamodel.DataStorageTypeHPC, p.configID, computePath, computePath)
	p.tasks = append(p.tasks, task)
	return nil
}

func (p *stagingPlanner) newTask(dir procmodel.StagingDirection) *procmodel.DataStagingTask {
	failure := procmodel.OnFailureActionRetry
	retries, order := 3, 0
	if dir == procmodel.StageOut {
		order = 4
	}
	return &procmodel.DataStagingTask{
		ProcessID: &p.processID, Direction: &dir,
		OnFailure: &failure, RetryCount: &retries, TaskOrder: &order,
	}
}

// writeLegacy fills the six columns the previous release reads, in the shape it
// executes: the storage side as the product names it, the work area as the cluster config.
func (p *stagingPlanner) writeLegacy(task *procmodel.DataStagingTask, dir procmodel.StagingDirection,
	typ datamodel.DataStorageType, storageID, storagePath, computePath string) {
	hpc := datamodel.DataStorageTypeHPC
	storageType := typ
	// The previous release knows only SCP and HPC; as SCP, another kind fails on its sentinel host.
	if typ != datamodel.DataStorageTypeSCP && typ != hpc {
		storageType = datamodel.DataStorageTypeSCP
	}
	configID, sid, sp, cp := p.configID, storageID, storagePath, computePath
	if dir == procmodel.StageIn {
		task.SourceDataStorageID, task.SourceDataStorageType, task.SourcePath = &sid, &storageType, &sp
		task.DestinationDataStorageID, task.DestinationDataStorageType, task.DestinationPath = &configID, &hpc, &cp
		return
	}
	task.SourceDataStorageID, task.SourceDataStorageType, task.SourcePath = &configID, &hpc, &cp
	task.DestinationDataStorageID, task.DestinationDataStorageType, task.DestinationPath = &sid, &storageType, &sp
}
