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

// Package data holds the activity that carries out a staging task: it moves a product
// between its storage and the run's work area through the storage SPI and the copy
// engine, or, for an output tracked in place, checks the job produced it.
package data

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/cschleiden/go-workflows/workflow"
	"gorm.io/gorm"

	datamodel "github.com/apache/airavata/api/data/model"
	datastorerepo "github.com/apache/airavata/api/data/repository"
	datasvc "github.com/apache/airavata/api/data/service"
	model "github.com/apache/airavata/api/process/model"
	processrepo "github.com/apache/airavata/api/process/repository"

	"github.com/apache/airavata/internal/orchestration/execution"
	"github.com/apache/airavata/internal/orchestration/workarea"
	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/transfer"
)

// Tasks carries out the data staging tasks of a process. Its methods are workflow
// activities.
type Tasks struct {
	processes        *processrepo.ProcessRepository
	dataStagingTasks *processrepo.DataStagingTaskRepository
	objects          *processrepo.StagingObjectRepository
	dataProducts     *datastorerepo.DataProductRepository
	storages         *datasvc.StorageOpener
	remover          *datasvc.ProductRemover
	workAreas        workarea.Areas
	engine           *transfer.Engine
	tracker          *execution.TaskTracker
}

// New returns the data staging tasks.
func New(processes *processrepo.ProcessRepository,
	dataStagingTasks *processrepo.DataStagingTaskRepository,
	objects *processrepo.StagingObjectRepository,
	dataProducts *datastorerepo.DataProductRepository,
	storages *datasvc.StorageOpener,
	remover *datasvc.ProductRemover,
	workAreas workarea.Areas,
	engine *transfer.Engine,
	tracker *execution.TaskTracker,
) *Tasks {
	return &Tasks{
		processes:        processes,
		dataStagingTasks: dataStagingTasks,
		objects:          objects,
		dataProducts:     dataProducts,
		storages:         storages,
		remover:          remover,
		workAreas:        workAreas,
		engine:           engine,
		tracker:          tracker,
	}
}

// CopyData carries out one staging task, recording the task's status as it goes.
func (a *Tasks) CopyData(ctx context.Context, executionContext *execution.Context, processId string, dataStagingTaskId string) (*execution.Context, error) {
	out, err := a.tracker.Track(ctx, processId, dataStagingTaskId, model.TaskTypeDataStaging, executionContext, func() (*execution.Context, error) {
		return executionContext, a.copyData(ctx, processId, dataStagingTaskId)
	})
	return out, permanentUnlessTransient(err)
}

// permanentUnlessTransient stops the workflow retrying a storage error that a retry cannot fix.
func permanentUnlessTransient(err error) error {
	var missing *missingOutputError
	if errors.As(err, &missing) {
		return err
	}
	switch storage.Classify(err) {
	case storage.ErrNotFound, storage.ErrPermission, storage.ErrAuth, storage.ErrExists, storage.ErrUnsupported, storage.ErrInvalid:
		return workflow.NewPermanentError(err)
	}
	return err
}

func (a *Tasks) copyData(ctx context.Context, processID, taskID string) error {
	process, err := execution.FindBatchProcess(ctx, a.processes, processID)
	if err != nil {
		return err
	}
	task, err := a.dataStagingTasks.FindByIDAndProcessID(ctx, taskID, processID)
	if err != nil {
		return err
	}
	task.LegacyShape()
	if task.StorageToStorage() {
		return a.copyBetweenStorages(ctx, process, task)
	}
	if task.Direction == nil || task.Strategy == nil || task.ComputePath == nil {
		return fmt.Errorf("staging task %s names no direction, strategy or work-area path", task.ID)
	}
	if task.MappingID != nil && task.DataProductID == nil {
		return workflow.NewPermanentError(fmt.Errorf("staging task %s: the data product it stages has been deleted", task.ID))
	}
	area, err := a.workAreas.For(process)
	if err != nil {
		return err
	}
	work, err := area.Store(ctx, process)
	if err != nil {
		return fmt.Errorf("opening the work area of process %s: %w", processID, err)
	}
	defer work.Close()
	slog.Info("Starting data staging task", "taskId", task.ID, "processId", processID,
		"direction", *task.Direction, "strategy", *task.Strategy)

	switch transfer.Strategy(*task.Strategy) {
	case transfer.InPlace:
		return a.checkInPlace(ctx, process, task, work)
	case transfer.Relay, transfer.ServerCopy:
		return a.move(ctx, process, task, work)
	}
	return fmt.Errorf("staging task %s uses strategy %s, which this server cannot carry out", task.ID, *task.Strategy)
}

// move transfers between the task's storage and the run's work area.
func (a *Tasks) move(ctx context.Context, process *model.Process, task *model.DataStagingTask, work storage.Store) error {
	typ, id, ok := storageSide(task)
	if !ok || task.StoragePath == nil {
		return fmt.Errorf("staging task %s: the storage it stages through has been deleted", task.ID)
	}
	actor := ""
	if process.OwnerID != nil {
		actor = *process.OwnerID
	}
	opened, err := a.storages.OpenLocation(ctx, typ, id, actor)
	if err != nil {
		return err
	}
	defer opened.Store.Close()

	src, srcPath, dst, dstPath := opened.Store, *task.StoragePath, work, *task.ComputePath
	if *task.Direction == model.StageOut {
		src, srcPath, dst, dstPath = work, *task.ComputePath, opened.Store, *task.StoragePath
	}
	strategy := transfer.Strategy(*task.Strategy)

	err = a.engine.RunTask(ctx, func() error {
		if task.IsDirectory {
			return a.moveTree(ctx, task, strategy, src, dirPrefix(srcPath), dst, dirPrefix(dstPath))
		}
		res, err := a.engine.CopyObject(ctx, strategy, src, srcPath, dst, dstPath)
		if err != nil {
			return err
		}
		mode := string(res.Mode)
		actual := model.TransferStrategy(res.Strategy)
		fields := map[string]any{
			"bytes_total": res.Bytes, "bytes_done": res.Bytes, "objects_total": 1, "objects_done": 1,
			"verification": string(res.Verification), "relay_mode": mode, "strategy": actual,
			"source_version": sourceVersion(res.Source, res.Observed()),
		}
		if err := a.objects.UpdateProgress(ctx, task.ID, fields); err != nil {
			return err
		}
		if *task.Direction == model.StageOut {
			return a.recordProduct(ctx, task, res.Bytes, res.Checksum(), res.Destination.VersionID)
		}
		return nil
	})
	return retryMissingOutput(task, srcPath, err)
}

// copyBetweenStorages copies a file from one data storage to another, as master did for SCP to SCP.
func (a *Tasks) copyBetweenStorages(ctx context.Context, process *model.Process, task *model.DataStagingTask) error {
	if task.SourceDataStorageID == nil || task.DestinationDataStorageID == nil ||
		task.SourcePath == nil || task.DestinationPath == nil {
		return fmt.Errorf("staging task %s names no source or destination storage and path", task.ID)
	}
	actor := ""
	if process.OwnerID != nil {
		actor = *process.OwnerID
	}
	src, err := a.storages.OpenLocation(ctx, *task.SourceDataStorageType, *task.SourceDataStorageID, actor)
	if err != nil {
		return err
	}
	defer src.Store.Close()
	dst, err := a.storages.OpenLocation(ctx, *task.DestinationDataStorageType, *task.DestinationDataStorageID, actor)
	if err != nil {
		return err
	}
	defer dst.Store.Close()
	slog.Info("Starting data staging task", "taskId", task.ID, "processId", process.ID, "direction", "STORAGE_TO_STORAGE")

	return a.engine.RunTask(ctx, func() error {
		res, err := a.engine.CopyObject(ctx, transfer.Relay, src.Store, *task.SourcePath, dst.Store, *task.DestinationPath)
		if err != nil {
			return err
		}
		return a.objects.UpdateProgress(ctx, task.ID, map[string]any{
			"bytes_total": res.Bytes, "bytes_done": res.Bytes, "objects_total": 1, "objects_done": 1,
			"verification": string(res.Verification), "relay_mode": string(res.Mode),
			"strategy": model.TransferStrategy(res.Strategy), "source_version": sourceVersion(res.Source, res.Observed()),
		})
	})
}

// missingOutputError is a stage-out whose work-area source is missing; it is retried.
type missingOutputError struct{ err error }

func (e *missingOutputError) Error() string {
	return "the job's output is not in the work area: " + e.err.Error()
}
func (e *missingOutputError) Unwrap() error { return e.err }

// retryMissingOutput marks a stage-out's not-found error on its work-area source as retryable.
func retryMissingOutput(task *model.DataStagingTask, srcPath string, err error) error {
	var se *storage.Error
	if *task.Direction != model.StageOut || !errors.As(err, &se) || se.Class != storage.ErrNotFound {
		return err
	}
	if strings.TrimSuffix(se.Path, "/") == strings.TrimSuffix(srcPath, "/") || strings.HasPrefix(se.Path, dirPrefix(srcPath)) {
		return &missingOutputError{err: err}
	}
	return err
}

// storageSide names where the storage side of a task lives: its data storage, or, for a
// product tracked in place on a cluster, the cluster config the six columns name.
func storageSide(task *model.DataStagingTask) (datamodel.DataStorageType, string, bool) {
	if task.DataStorageID != nil {
		return datamodel.DataStorageTypeSCP, *task.DataStorageID, true
	}
	typ, id := task.SourceDataStorageType, task.SourceDataStorageID
	if *task.Direction == model.StageOut {
		typ, id = task.DestinationDataStorageType, task.DestinationDataStorageID
	}
	if typ != nil && id != nil && *typ == datamodel.DataStorageTypeHPC {
		return *typ, *id, true
	}
	return "", "", false
}

func (a *Tasks) moveTree(ctx context.Context, task *model.DataStagingTask, strategy transfer.Strategy,
	src storage.Store, srcPrefix string, dst storage.Store, dstPrefix string) error {
	journal := &journal{objects: a.objects, taskID: task.ID}
	progress := func(p transfer.Progress) {
		if err := a.objects.UpdateProgress(ctx, task.ID, map[string]any{
			"bytes_total": p.BytesTotal, "bytes_done": p.BytesDone, "objects_total": p.ObjectsTotal, "objects_done": p.ObjectsDone,
		}); err != nil {
			slog.Warn("Could not record staging progress", "taskId", task.ID, "error", err)
		}
	}
	res, err := a.engine.CopyTree(ctx, strategy, src, srcPrefix, dst, dstPrefix, journal, progress)
	if err != nil {
		return err
	}
	if res.Objects == 0 {
		if err := requireSourceDir(ctx, src, srcPrefix); err != nil {
			return err
		}
	}
	if err := a.objects.UpdateProgress(ctx, task.ID, map[string]any{
		"bytes_total": res.Bytes, "bytes_done": res.Bytes, "objects_total": res.Objects, "objects_done": res.Objects,
		"verification": string(res.Verification), "relay_mode": string(res.Mode),
		"source_version": "manifest:sha256:" + res.ManifestDigest,
	}); err != nil {
		return err
	}
	if *task.Direction == model.StageOut {
		checksum := ""
		if res.Verification == transfer.VerifiedChecksum {
			checksum = "sha256:" + res.ManifestDigest
		}
		return a.recordProduct(ctx, task, res.Bytes, checksum, "")
	}
	return nil
}

// requireSourceDir fails an empty tree copy whose source directory is missing, where the store can tell.
func requireSourceDir(ctx context.Context, src storage.Store, prefix string) error {
	d, ok := src.(storage.DirStatter)
	if !ok || prefix == "" {
		return nil
	}
	exists, err := d.DirExists(ctx, prefix)
	if err != nil {
		return err
	}
	if !exists {
		return storage.Wrap(storage.ErrNotFound, "list", prefix, errors.New("source directory does not exist"))
	}
	return nil
}

// checkInPlace checks an output tracked in place exists where the job wrote it. When it
// does not, the product launch registered for this mapping is deleted with its shares —
// that product only, never every product registered at the same path.
func (a *Tasks) checkInPlace(ctx context.Context, process *model.Process, task *model.DataStagingTask, work storage.Store) error {
	info, err := work.Stat(ctx, *task.ComputePath)
	if errors.Is(err, storage.ErrNotFound) {
		productID, err := a.inPlaceProduct(ctx, process, task)
		if err != nil || productID == "" {
			return err
		}
		removed, err := a.remover.RemoveUnproduced(ctx, productID, func(p *datamodel.DataProduct) bool {
			return !movedSince(task, p)
		})
		if removed {
			slog.Warn("Output tracked in place was not produced; removed its data product",
				"taskId", task.ID, "processId", process.ID, "productId", productID)
		}
		return err
	}
	if err != nil {
		return err
	}
	level, checksum := transfer.VerifiedSizeOnly, ""
	if h, ok := work.(storage.Hasher); ok {
		if sum, err := h.Hash(ctx, *task.ComputePath, storage.SHA256); err == nil {
			level, checksum = transfer.VerifiedChecksum, "sha256:"+sum
		}
	}
	if err := a.objects.UpdateProgress(ctx, task.ID, map[string]any{
		"bytes_total": info.Size, "bytes_done": info.Size, "objects_total": 1, "objects_done": 1,
		"verification": string(level), "source_version": sourceVersion(info, checksum),
	}); err != nil {
		return err
	}
	return a.recordProduct(ctx, task, info.Size, checksum, "")
}

// inPlaceProduct names the product an in-place task serves. A task written by the
// previous release carries no product id; it is then the one product at that location
// the run's owner registered, and nothing is deleted if that is ambiguous.
func (a *Tasks) inPlaceProduct(ctx context.Context, process *model.Process, task *model.DataStagingTask) (string, error) {
	if task.DataProductID != nil {
		return *task.DataProductID, nil
	}
	if task.SourceDataStorageID == nil || process.OwnerID == nil {
		return "", nil
	}
	products, err := a.dataProducts.FindByDataStorageID(ctx, *task.SourceDataStorageID)
	if err != nil {
		return "", err
	}
	var match []string
	for _, p := range products {
		if p.DataStorageType == datamodel.DataStorageTypeHPC && p.Path != nil && *p.Path == *task.ComputePath && p.OwnedBy(*process.OwnerID) {
			match = append(match, p.ID)
		}
	}
	if len(match) != 1 {
		slog.Warn("Output tracked in place was not produced, and its product cannot be identified; leaving products alone",
			"taskId", task.ID, "candidates", len(match))
		return "", nil
	}
	return match[0], nil
}

// recordProduct stores what a stage-out verified on the product it wrote.
func (a *Tasks) recordProduct(ctx context.Context, task *model.DataStagingTask, size int64, checksum, versionID string) error {
	if task.DataProductID == nil {
		return nil
	}
	product, err := a.dataProducts.FindByID(ctx, *task.DataProductID)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if movedSince(task, product) {
		return nil
	}
	now := time.Now().UnixMilli()
	provisioned := datamodel.ProvisionStatusProvisioned
	product.ProvisionStatus, product.SizeBytes, product.VerifiedAt = &provisioned, &size, &now
	product.Checksum = nonEmpty(checksum)
	product.VersionID = nonEmpty(versionID)
	ok, err := a.dataProducts.RecordVerified(ctx, product)
	if err == nil && !ok {
		slog.Info("Data product changed during its stage-out; its record was not updated", "taskId", task.ID, "dataProductId", product.ID)
	}
	return err
}

// movedSince reports a product re-pointed away from where the task wrote it.
func movedSince(task *model.DataStagingTask, product *datamodel.DataProduct) bool {
	return task.ProductMoved(product)
}

func nonEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func dirPrefix(p string) string {
	if strings.HasSuffix(p, "/") {
		return p
	}
	return p + "/"
}

// sourceVersion records the source's version (or revision) and checksum seen at transfer.
func sourceVersion(info storage.ObjectInfo, checksum string) string {
	v := info.VersionID
	if v == "" {
		v = info.Revision
	}
	parts := []string{}
	if v != "" {
		parts = append(parts, "revision:"+v)
	}
	if checksum != "" {
		parts = append(parts, checksum)
	}
	return strings.Join(parts, " ")
}

// journal records a tree copy's verified objects in data_staging_objects.
type journal struct {
	objects *processrepo.StagingObjectRepository
	taskID  string
}

func (j *journal) Completed(ctx context.Context) (map[string]transfer.Entry, error) {
	rows, err := j.objects.FindByTaskID(ctx, j.taskID)
	if err != nil {
		return nil, err
	}
	out := make(map[string]transfer.Entry, len(rows))
	for _, r := range rows {
		out[r.Path] = transfer.Entry{Path: r.Path, Size: r.SizeBytes, SHA256: deref(r.SHA256), CRC32C: deref(r.CRC32C), Revision: deref(r.Revision),
			Verification: transfer.Verification(deref(r.Verification))}
	}
	return out, nil
}

func (j *journal) Record(ctx context.Context, e transfer.Entry) error {
	return j.objects.Upsert(ctx, &model.DataStagingObject{
		TaskID: j.taskID, Path: e.Path, SizeBytes: e.Size,
		SHA256: nonEmpty(e.SHA256), CRC32C: nonEmpty(e.CRC32C), Revision: nonEmpty(e.Revision),
		Verification: nonEmpty(string(e.Verification)), CompletedAt: time.Now().UnixMilli(),
	})
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
