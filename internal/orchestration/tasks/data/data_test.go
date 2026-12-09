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

package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/cschleiden/go-workflows/workflow"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	appmodel "github.com/apache/airavata/api/application/model"
	computemodel "github.com/apache/airavata/api/compute/model"
	computerepo "github.com/apache/airavata/api/compute/repository"
	credmodel "github.com/apache/airavata/api/credentials/model"
	datamodel "github.com/apache/airavata/api/data/model"
	datarepo "github.com/apache/airavata/api/data/repository"
	datasvc "github.com/apache/airavata/api/data/service"
	iammodel "github.com/apache/airavata/api/iam/model"
	model "github.com/apache/airavata/api/process/model"
	processrepo "github.com/apache/airavata/api/process/repository"
	sharingmodel "github.com/apache/airavata/api/sharing/model"
	sharingrepo "github.com/apache/airavata/api/sharing/repository"
	"github.com/apache/airavata/internal/db"
	"github.com/apache/airavata/internal/orchestration/execution"
	"github.com/apache/airavata/internal/orchestration/workarea"
	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/memstore"
	"github.com/apache/airavata/internal/storage/sshfs"
	"github.com/apache/airavata/internal/storage/transfer"
)

// sshStandIn registers as the SCP driver and keeps each host's files in a memstore
// bucket named after the host.
type sshStandIn struct {
	mem *memstore.Driver
	// sizeOnly names hosts that prove nothing but an object's size.
	sizeOnly map[string]bool
}

func (s sshStandIn) Kind() storage.Kind                { return storage.KindSCP }
func (s sshStandIn) CredentialKinds() []credmodel.Kind { return nil }
func (s sshStandIn) PathRules() storage.PathRules      { return sshfs.SCP(nil).PathRules() }
func (s sshStandIn) ConfigSchema() json.RawMessage     { return sshfs.SCP(nil).ConfigSchema() }
func (s sshStandIn) URI(c storage.Config, p string) string {
	return sshfs.SCP(nil).URI(c, p)
}
func (s sshStandIn) ParseConfig(raw json.RawMessage) (storage.Config, error) {
	return sshfs.SCP(nil).ParseConfig(raw)
}
func (s sshStandIn) Open(ctx context.Context, t storage.Target) (storage.Store, error) {
	host := t.Config.(sshfs.Config).Host
	st, err := s.mem.Open(ctx, storage.Target{Config: memstore.Config{Bucket: host}})
	if err != nil {
		return nil, err
	}
	if s.sizeOnly[host] {
		return sizeOnlyStore{Store: st, dirs: st.(storage.DirStatter)}, nil
	}
	return st, nil
}

// sizeOnlyStore is a host whose writes report no checksum and that cannot hash.
type sizeOnlyStore struct {
	storage.Store
	dirs storage.DirStatter
}

func (s sizeOnlyStore) DirExists(ctx context.Context, p string) (bool, error) {
	return s.dirs.DirExists(ctx, p)
}

func (s sizeOnlyStore) NewWriter(ctx context.Context, p string, o storage.WriteOptions) (storage.Writer, error) {
	w, err := s.Store.NewWriter(ctx, p, o)
	return sizeOnlyWriter{w}, err
}

type sizeOnlyWriter struct{ storage.Writer }

func (w sizeOnlyWriter) Commit() (storage.ObjectInfo, error) {
	info, err := w.Writer.Commit()
	info.Checksums = nil
	return info, err
}

type fixture struct {
	t     *testing.T
	gdb   *gorm.DB
	tasks *Tasks
	mem   *memstore.Driver
	// sizeOnly names hosts that prove nothing but an object's size.
	sizeOnly map[string]bool
}

const (
	workHost    = "hpc.example.edu"
	storageHost = "lab.example.edu"
	workDir     = "/scratch/p1/"
)

func newFixture(t *testing.T) *fixture {
	t.Helper()
	gdb, err := gorm.Open(sqlite.Open("file::memory:?_pragma=foreign_keys(1)"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	// Every connection to file::memory: is a separate database; the copy engine works in parallel.
	if sqlDB, err := gdb.DB(); err == nil {
		sqlDB.SetMaxOpenConns(1)
	}
	if err := db.AutoMigrate(gdb); err != nil {
		t.Fatalf("automigrate: %v", err)
	}
	alice, job := "alice", model.ProcessTypeBatchJob
	host, login, cred := storageHost, "lab", "key1"
	for _, row := range []any{
		&iammodel.User{ID: alice, CreatedAt: 1},
		&credmodel.SSHCredential{ID: cred, SSHCredentialName: "k", PublicKey: "p", PrivateKey: "x", OwnerID: alice},
		&computemodel.SlurmCluster{ID: "c1", ClusterName: "c", HeadnodeHost: workHost, HeadnodePort: 22},
		&computemodel.SlurmClusterConfig{ID: "cfg1", SlurmClusterID: "c1", LoginUser: "runner", WorkRoot: "/scratch", SSHCredentialID: &cred, OwnerID: &alice},
		&datamodel.DataStorage{ID: "stor1", HostName: &host, LoginUser: &login, SSHCredentialID: &cred, OwnerID: &alice},
		&appmodel.BatchJobConfig{ID: "bjc1", WallTimeMinutes: 10, Allocation: "A"},
		&model.Process{ID: "p1", OwnerID: &alice, ProcessType: &job},
		&model.BatchJobProcess{ID: "b1", ProcessID: ptr("p1"), SlurmClusterConfigID: "cfg1", BatchJobConfigID: "bjc1"},
	} {
		if err := gdb.Create(row).Error; err != nil {
			t.Fatalf("seed %T: %v", row, err)
		}
	}

	mem := memstore.NewHost()
	sizeOnly := map[string]bool{}
	registry := storage.NewRegistry(sshStandIn{mem: mem, sizeOnly: sizeOnly})
	configs := computerepo.NewSlurmClusterConfigRepository(gdb)
	slurm := workarea.NewSlurm(configs, registry)
	products := datarepo.NewDataProductRepository(gdb)
	tasks := New(processrepo.NewProcessRepository(gdb), processrepo.NewDataStagingTaskRepository(gdb),
		processrepo.NewStagingObjectRepository(gdb), products,
		datasvc.NewStorageOpener(registry, datarepo.NewDataStorageRepository(gdb), nil, slurm),
		datasvc.NewProductRemover(gdb, products, sharingrepo.NewRepository(gdb)),
		workarea.Areas{model.ProcessTypeBatchJob: slurm}, transfer.NewEngine(transfer.Limits{}),
		execution.NewTaskTracker(processrepo.NewTaskStatusRepository(gdb)))
	return &fixture{t: t, gdb: gdb, tasks: tasks, mem: mem, sizeOnly: sizeOnly}
}

func ptr[T any](v T) *T { return &v }

func (f *fixture) product(id, path string, typ datamodel.DataStorageType, storageID string, isFile bool) {
	f.t.Helper()
	if err := f.gdb.Create(&datamodel.DataProduct{ID: id, Path: &path, DataStorageType: typ, DataStorageID: &storageID,
		IsFile: isFile, OwnerID: ptr("alice"), CreatedAt: 1}).Error; err != nil {
		f.t.Fatalf("seed product: %v", err)
	}
}

func (f *fixture) task(t *model.DataStagingTask) string {
	f.t.Helper()
	t.ProcessID = ptr("p1")
	if err := f.gdb.Create(t).Error; err != nil {
		f.t.Fatalf("seed task: %v", err)
	}
	return t.ID
}

func (f *fixture) run(taskID string) error {
	return f.tasks.copyData(context.Background(), "p1", taskID)
}

func (f *fixture) reload(taskID string) model.DataStagingTask {
	f.t.Helper()
	var out model.DataStagingTask
	if err := f.gdb.First(&out, "task_id = ?", taskID).Error; err != nil {
		f.t.Fatalf("reload: %v", err)
	}
	return out
}

func newTask(dir model.StagingDirection, strategy model.TransferStrategy, product, storagePath, computePath string, isDir bool) *model.DataStagingTask {
	return &model.DataStagingTask{Direction: &dir, Strategy: &strategy, DataProductID: &product,
		DataStorageID: ptr("stor1"), StoragePath: &storagePath, ComputePath: &computePath, IsDirectory: isDir}
}

// inPlaceTask is an output tracked in place as launch plans it, on cluster config cfg1.
func inPlaceTask(product, path string) *model.DataStagingTask {
	t := newTask(model.StageOut, model.StrategyInPlace, product, path, path, false)
	hpc := datamodel.DataStorageTypeHPC
	t.DataStorageID = nil
	t.SourceDataStorageID, t.SourceDataStorageType, t.SourcePath = ptr("cfg1"), &hpc, &path
	t.DestinationDataStorageID, t.DestinationDataStorageType, t.DestinationPath = ptr("cfg1"), &hpc, &path
	return t
}

func TestStageInFileStreamsAndRecordsWhatWasProven(t *testing.T) {
	f := newFixture(t)
	f.product("in", "/data/in.txt", datamodel.DataStorageTypeSCP, "stor1", true)
	f.mem.Bucket(storageHost).Put("/data/in.txt", []byte("sequence"))
	id := f.task(newTask(model.StageIn, model.StrategyRelay, "in", "/data/in.txt", workDir+"in", false))

	if err := f.run(id); err != nil {
		t.Fatalf("copyData: %v", err)
	}
	if got, _ := f.mem.Bucket(workHost).Get(workDir + "in"); string(got) != "sequence" {
		t.Errorf("work area holds %q", got)
	}
	task := f.reload(id)
	if str(task.Verification) != "CHECKSUM" || *task.BytesDone != 8 || !strings.Contains(str(task.SourceVersion), "sha256:") ||
		str(task.RelayMode) != "STREAM" {
		t.Errorf("task after stage-in = %+v", task)
	}
}

func TestStageOutDirectoryRecordsManifestOnTheProduct(t *testing.T) {
	f := newFixture(t)
	f.product("out", "/data/results/", datamodel.DataStorageTypeSCP, "stor1", false)
	for _, name := range []string{"a.txt", "sub/b.txt"} {
		f.mem.Bucket(workHost).Put(workDir+"logs/"+name, []byte(name))
	}
	id := f.task(newTask(model.StageOut, model.StrategyRelay, "out", "/data/results/", workDir+"logs/", true))
	if err := f.run(id); err != nil {
		t.Fatalf("copyData: %v", err)
	}
	if keys := f.mem.Bucket(storageHost).Keys(); len(keys) != 2 || keys[1] != "/data/results/sub/b.txt" {
		t.Errorf("storage holds %v", keys)
	}
	var product datamodel.DataProduct
	f.gdb.First(&product, "data_id = ?", "out")
	if product.SizeBytes == nil || *product.SizeBytes != 14 || !strings.HasPrefix(str(product.Checksum), "sha256:") || product.VerifiedAt == nil {
		t.Errorf("product after stage-out = %+v", product)
	}

	// A retry finds every object verified and copies nothing.
	f.mem.Bucket(workHost).Put(workDir+"logs/a.txt", []byte("changed at source, not at destination"))
	if err := f.run(id); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if got, _ := f.mem.Bucket(storageHost).Get("/data/results/a.txt"); string(got) != "a.txt" {
		t.Errorf("retry recopied a verified object: %q", got)
	}
}

// A stage-out the storage proved only by size records the size and no checksum, for a
// file and for a directory.
func TestSizeOnlyStageOutRecordsNoChecksum(t *testing.T) {
	f := newFixture(t)
	f.sizeOnly[storageHost] = true
	f.product("file", "/data/out.txt", datamodel.DataStorageTypeSCP, "stor1", true)
	f.product("dir", "/data/results/", datamodel.DataStorageTypeSCP, "stor1", false)
	f.mem.Bucket(workHost).Put(workDir+"out.txt", []byte("output"))
	f.mem.Bucket(workHost).Put(workDir+"logs/a.txt", []byte("a"))
	for _, id := range []string{
		f.task(newTask(model.StageOut, model.StrategyRelay, "file", "/data/out.txt", workDir+"out.txt", false)),
		f.task(newTask(model.StageOut, model.StrategyRelay, "dir", "/data/results/", workDir+"logs/", true)),
	} {
		if err := f.run(id); err != nil {
			t.Fatalf("copyData: %v", err)
		}
		if task := f.reload(id); str(task.Verification) != "SIZE_ONLY" || !strings.Contains(str(task.SourceVersion), "sha256:") {
			t.Errorf("task = %s, source version %q; want SIZE_ONLY with the hash read", str(task.Verification), str(task.SourceVersion))
		}
	}
	for _, id := range []string{"file", "dir"} {
		var product datamodel.DataProduct
		f.gdb.First(&product, "data_id = ?", id)
		if product.SizeBytes == nil || product.Checksum != nil {
			t.Errorf("product %s = size %v, checksum %q; want a size and no checksum", id, product.SizeBytes, str(product.Checksum))
		}
	}
}

// The journal keeps each object's verification, so a retry that skips every object still
// reports what their transfers proved rather than size only.
func TestRetriedDirectoryKeepsWhatItsObjectsProved(t *testing.T) {
	f := newFixture(t)
	f.product("out", "/data/results/", datamodel.DataStorageTypeSCP, "stor1", false)
	f.mem.Bucket(workHost).Put(workDir+"logs/a.txt", []byte("a"))
	id := f.task(newTask(model.StageOut, model.StrategyRelay, "out", "/data/results/", workDir+"logs/", true))
	if err := f.run(id); err != nil {
		t.Fatalf("copyData: %v", err)
	}
	if err := f.run(id); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if task := f.reload(id); str(task.Verification) != "CHECKSUM" {
		t.Errorf("retry that skipped every object recorded %s, want CHECKSUM", str(task.Verification))
	}
}

// An output tracked in place that was not produced removes its own product, with its
// shares — and no other product registered at the same path (E-12).
func TestInPlaceOutputNotProducedRemovesOnlyItsProduct(t *testing.T) {
	f := newFixture(t)
	path := workDir + "model.pdb"
	f.product("mine", path, datamodel.DataStorageTypeHPC, "cfg1", true)
	f.product("other", path, datamodel.DataStorageTypeHPC, "cfg1", true)
	share := &sharingmodel.Sharing{ResourceType: sharingmodel.ResourceTypeDataProduct, ResourceID: "mine",
		PrincipalType: sharingmodel.PrincipalTypeUser, PrincipalID: "alice", Permission: sharingmodel.AccessPermissionRead}
	if err := f.gdb.Create(share).Error; err != nil {
		t.Fatalf("seed share: %v", err)
	}
	inPlace := inPlaceTask("mine", path)
	id := f.task(inPlace)

	if err := f.run(id); err != nil {
		t.Fatalf("copyData: %v", err)
	}
	var left []string
	f.gdb.Model(&datamodel.DataProduct{}).Pluck("data_id", &left)
	if len(left) != 1 || left[0] != "other" {
		t.Errorf("products left = %v, want only the other product", left)
	}
	var shares int64
	f.gdb.Model(&sharingmodel.Sharing{}).Where("resource_id = ?", "mine").Count(&shares)
	if shares != 0 {
		t.Errorf("%d shares of the removed product remain", shares)
	}
	// A retried activity finds the product already gone and succeeds.
	if err := f.run(id); err != nil {
		t.Errorf("retry after the product was removed: %v", err)
	}
}

func TestInPlaceOutputProducedRecordsSize(t *testing.T) {
	f := newFixture(t)
	path := workDir + "model.pdb"
	f.product("mine", path, datamodel.DataStorageTypeHPC, "cfg1", true)
	f.mem.Bucket(workHost).Put(path, []byte("ATOM"))
	inPlace := inPlaceTask("mine", path)
	if err := f.run(f.task(inPlace)); err != nil {
		t.Fatalf("copyData: %v", err)
	}
	var product datamodel.DataProduct
	f.gdb.First(&product, "data_id = ?", "mine")
	if product.SizeBytes == nil || *product.SizeBytes != 4 {
		t.Errorf("product = %+v, want its size recorded", product)
	}
}

// A stage-out, or an in-place output the job produced, leaves its product PROVISIONED.
func TestRecordedOutputsAreProvisioned(t *testing.T) {
	f := newFixture(t)
	f.product("file", "/data/out.txt", datamodel.DataStorageTypeSCP, "stor1", true)
	f.product("dir", "/data/results/", datamodel.DataStorageTypeSCP, "stor1", false)
	inPlacePath := workDir + "model.pdb"
	f.product("inplace", inPlacePath, datamodel.DataStorageTypeHPC, "cfg1", true)
	f.mem.Bucket(workHost).Put(workDir+"out.txt", []byte("output"))
	f.mem.Bucket(workHost).Put(workDir+"logs/a.txt", []byte("a"))
	f.mem.Bucket(workHost).Put(inPlacePath, []byte("ATOM"))
	for _, task := range []*model.DataStagingTask{
		newTask(model.StageOut, model.StrategyRelay, "file", "/data/out.txt", workDir+"out.txt", false),
		newTask(model.StageOut, model.StrategyRelay, "dir", "/data/results/", workDir+"logs/", true),
		inPlaceTask("inplace", inPlacePath),
	} {
		if err := f.run(f.task(task)); err != nil {
			t.Fatalf("copyData: %v", err)
		}
	}
	for _, id := range []string{"file", "dir", "inplace"} {
		var product datamodel.DataProduct
		f.gdb.First(&product, "data_id = ?", id)
		if product.ProvisionStatus == nil || *product.ProvisionStatus != datamodel.ProvisionStatusProvisioned {
			t.Errorf("product %s provision status = %v, want PROVISIONED", id, product.ProvisionStatus)
		}
	}
}

// A task the previous release wrote carries only the six source/destination columns,
// and is executed the same way.
func TestPreviousReleaseTaskShapeIsExecuted(t *testing.T) {
	f := newFixture(t)
	f.mem.Bucket(storageHost).Put("/data/in.txt", []byte("legacy"))
	scp, hpc := datamodel.DataStorageTypeSCP, datamodel.DataStorageTypeHPC
	id := f.task(&model.DataStagingTask{
		SourceDataStorageID: ptr("stor1"), SourceDataStorageType: &scp, SourcePath: ptr("/data/in.txt"),
		DestinationDataStorageID: ptr("cfg1"), DestinationDataStorageType: &hpc, DestinationPath: ptr(workDir + "in"),
	})
	if err := f.run(id); err != nil {
		t.Fatalf("copyData: %v", err)
	}
	if got, _ := f.mem.Bucket(workHost).Get(workDir + "in"); string(got) != "legacy" {
		t.Errorf("work area holds %q", got)
	}
}

// A previous-release task staging an earlier run's in-place output into this run names
// two different cluster paths: it is a stage-in, not an output tracked in place.
func TestPreviousReleaseHPCStageInIsStagedIn(t *testing.T) {
	f := newFixture(t)
	f.mem.Bucket(workHost).Put("/scratch/p0/model.pdb", []byte("ATOM"))
	hpc := datamodel.DataStorageTypeHPC
	task := &model.DataStagingTask{
		SourceDataStorageID: ptr("cfg1"), SourceDataStorageType: &hpc, SourcePath: ptr("/scratch/p0/model.pdb"),
		DestinationDataStorageID: ptr("cfg1"), DestinationDataStorageType: &hpc, DestinationPath: ptr(workDir + "model.pdb"),
	}
	id := f.task(task)
	if err := f.run(id); err != nil {
		t.Fatalf("copyData: %v", err)
	}
	if got, _ := f.mem.Bucket(workHost).Get(workDir + "model.pdb"); string(got) != "ATOM" {
		t.Errorf("work area holds %q, want the earlier run's output staged in", got)
	}

	same := &model.DataStagingTask{
		SourceDataStorageID: ptr("cfg1"), SourceDataStorageType: &hpc, SourcePath: ptr(workDir + "out"),
		DestinationDataStorageID: ptr("cfg1"), DestinationDataStorageType: &hpc, DestinationPath: ptr(workDir + "out"),
	}
	same.LegacyShape()
	if *same.Direction != model.StageOut || *same.Strategy != model.StrategyInPlace {
		t.Errorf("same-path task = %s %s, want STAGE_OUT IN_PLACE", *same.Direction, *same.Strategy)
	}
}

func str(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// A DIRECTORY output whose directory the job never created fails rather than recording
// an empty product, and so does a DIRECTORY input whose source directory is gone.
func TestMissingSourceDirectoryFailsTheTask(t *testing.T) {
	f := newFixture(t)
	f.product("out", "/data/results/", datamodel.DataStorageTypeSCP, "stor1", false)
	out := f.task(newTask(model.StageOut, model.StrategyRelay, "out", "/data/results/", workDir+"logs/", true))
	if err := f.run(out); !errors.Is(err, storage.ErrNotFound) {
		t.Errorf("stage-out of a missing directory = %v, want ErrNotFound", err)
	}
	var product datamodel.DataProduct
	f.gdb.First(&product, "data_id = ?", "out")
	if product.VerifiedAt != nil {
		t.Errorf("product recorded as verified: %+v", product)
	}

	f.product("in", "/data/db/", datamodel.DataStorageTypeSCP, "stor1", false)
	in := f.task(newTask(model.StageIn, model.StrategyRelay, "in", "/data/db/", workDir+"db/", true))
	if err := f.run(in); !errors.Is(err, storage.ErrNotFound) {
		t.Errorf("stage-in of a missing directory = %v, want ErrNotFound", err)
	}
}

// Staging a mapped product that was deleted fails at once, and a stage-out writes nothing to
// the old path: no retry brings the product back.
func TestStagingADeletedProductIsNotRetried(t *testing.T) {
	f := newFixture(t)
	f.mem.Bucket(workHost).Put(workDir+"in.txt", []byte("result"))
	for _, dir := range []model.StagingDirection{model.StageIn, model.StageOut} {
		task := newTask(dir, model.StrategyRelay, "", "/data/in.txt", workDir+"in.txt", false)
		task.DataProductID, task.MappingID = nil, ptr("m-"+string(dir))
		if err := permanentUnlessTransient(f.run(f.task(task))); err == nil || workflow.CanRetry(err) {
			t.Errorf("%s of a deleted product: %v, want a permanent failure", dir, err)
		}
	}
	if keys := f.mem.Bucket(storageHost).Keys(); len(keys) != 0 {
		t.Errorf("storage holds %v, want nothing written", keys)
	}
}

// A product re-pointed since its stage-out was planned is not given what that copy verified.
func TestStageOutDoesNotRecordOnARepointedProduct(t *testing.T) {
	f := newFixture(t)
	f.product("out", "/data/elsewhere.txt", datamodel.DataStorageTypeSCP, "stor1", true)
	f.mem.Bucket(workHost).Put(workDir+"out.txt", []byte("result"))
	id := f.task(newTask(model.StageOut, model.StrategyRelay, "out", "/data/out.txt", workDir+"out.txt", false))
	if err := f.run(id); err != nil {
		t.Fatalf("copyData: %v", err)
	}
	var product datamodel.DataProduct
	f.gdb.First(&product, "data_id = ?", "out")
	if product.SizeBytes != nil || product.Checksum != nil || product.VerifiedAt != nil {
		t.Errorf("re-pointed product after stage-out = %+v, want nothing recorded", product)
	}
}

// Only a transient storage error, or an unclassified one, is left for the workflow to retry.
func TestOnlyRetryableErrorsAreRetried(t *testing.T) {
	for _, tc := range []struct {
		err   error
		retry bool
	}{
		{storage.Wrap(storage.ErrTransient, "read", "p", errors.New("timeout")), true},
		{errors.New("unclassified"), true},
		{storage.Wrap(storage.ErrNotFound, "read", "p", errors.New("gone")), false},
		{storage.Wrap(storage.ErrPermission, "read", "p", errors.New("denied")), false},
		{storage.Wrap(storage.ErrInvalid, "read", "p", errors.New("bad")), false},
	} {
		if got := workflow.CanRetry(permanentUnlessTransient(tc.err)); got != tc.retry {
			t.Errorf("%v: retried = %v, want %v", tc.err, got, tc.retry)
		}
	}
}

// An in-place product re-pointed while its run ran is neither removed nor overwritten.
func TestInPlaceOutputLeavesARepointedProductAlone(t *testing.T) {
	path := workDir + "model.pdb"
	for _, tc := range []struct {
		name, path, storage string
		typ                 datamodel.DataStorageType
	}{
		{"to a storage", "/data/model.pdb", "stor1", datamodel.DataStorageTypeSCP},
		{"to another path", workDir + "other.pdb", "cfg1", datamodel.DataStorageTypeHPC},
	} {
		for _, produced := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, produced %v", tc.name, produced), func(t *testing.T) {
				f := newFixture(t)
				f.product("mine", tc.path, tc.typ, tc.storage, true)
				share := &sharingmodel.Sharing{ResourceType: sharingmodel.ResourceTypeDataProduct, ResourceID: "mine",
					PrincipalType: sharingmodel.PrincipalTypeUser, PrincipalID: "alice", Permission: sharingmodel.AccessPermissionRead}
				if err := f.gdb.Create(share).Error; err != nil {
					t.Fatalf("seed share: %v", err)
				}
				if produced {
					f.mem.Bucket(workHost).Put(path, []byte("ATOM"))
				}
				if err := f.run(f.task(inPlaceTask("mine", path))); err != nil {
					t.Fatalf("copyData: %v", err)
				}
				var product datamodel.DataProduct
				if err := f.gdb.First(&product, "data_id = ?", "mine").Error; err != nil {
					t.Fatalf("re-pointed product was removed: %v", err)
				}
				if product.SizeBytes != nil || product.Checksum != nil || product.VerifiedAt != nil {
					t.Errorf("re-pointed product = %+v, want nothing recorded", product)
				}
				var shares int64
				f.gdb.Model(&sharingmodel.Sharing{}).Where("resource_id = ?", "mine").Count(&shares)
				if shares != 1 {
					t.Errorf("shares of the re-pointed product = %d, want 1", shares)
				}
			})
		}
	}
}

// The remover deletes nothing when the product moves between the check and the delete.
func TestRemoveUnproducedSkipsAProductMovedBeforeTheDelete(t *testing.T) {
	f := newFixture(t)
	path := workDir + "model.pdb"
	f.product("mine", path, datamodel.DataStorageTypeHPC, "cfg1", true)
	remover := datasvc.NewProductRemover(f.gdb, datarepo.NewDataProductRepository(f.gdb), sharingrepo.NewRepository(f.gdb))
	removed, err := remover.RemoveUnproduced(context.Background(), "mine", func(*datamodel.DataProduct) bool {
		if err := f.gdb.Model(&datamodel.DataProduct{}).Where("data_id = ?", "mine").Update("path", workDir+"moved").Error; err != nil {
			t.Fatalf("re-point: %v", err)
		}
		return true
	})
	if err != nil || removed {
		t.Fatalf("RemoveUnproduced = %v, %v; want nothing removed", removed, err)
	}
	var n int64
	f.gdb.Model(&datamodel.DataProduct{}).Where("data_id = ?", "mine").Count(&n)
	if n != 1 {
		t.Errorf("product moved before the delete was removed")
	}
}

// A task naming two data storages copies from one to the other, as master did, and
// never reads the run's work area.
func TestStorageToStorageTaskCopiesBetweenStorages(t *testing.T) {
	f := newFixture(t)
	host, login, cred := "archive.example.edu", "arc", "key1"
	if err := f.gdb.Create(&datamodel.DataStorage{ID: "stor2", HostName: &host, LoginUser: &login,
		SSHCredentialID: &cred, OwnerID: ptr("alice")}).Error; err != nil {
		t.Fatalf("seed storage: %v", err)
	}
	f.mem.Bucket(storageHost).Put("/data/in.txt", []byte("from the lab"))
	f.mem.Bucket(workHost).Put("/data/in.txt", []byte("cluster file"))
	scp := datamodel.DataStorageTypeSCP
	id := f.task(&model.DataStagingTask{
		SourceDataStorageID: ptr("stor1"), SourceDataStorageType: &scp, SourcePath: ptr("/data/in.txt"),
		DestinationDataStorageID: ptr("stor2"), DestinationDataStorageType: &scp, DestinationPath: ptr("/archive/in.txt"),
	})
	if err := f.run(id); err != nil {
		t.Fatalf("copyData: %v", err)
	}
	if got, _ := f.mem.Bucket(host).Get("/archive/in.txt"); string(got) != "from the lab" {
		t.Errorf("destination holds %q, want the source storage's file", got)
	}
	if task := f.reload(id); task.ObjectsDone == nil || *task.ObjectsDone != 1 || task.Verification == nil {
		t.Errorf("task progress = %+v, want one verified object", task)
	}

	missing := f.task(&model.DataStagingTask{
		SourceDataStorageID: ptr("stor1"), SourceDataStorageType: &scp, SourcePath: ptr("/data/gone.txt"),
		DestinationDataStorageID: ptr("stor2"), DestinationDataStorageType: &scp, DestinationPath: ptr("/archive/gone.txt"),
	})
	if err := f.run(missing); !errors.Is(err, storage.ErrNotFound) {
		t.Errorf("copy of a missing source = %v, want ErrNotFound", err)
	}
}

// A staged file keeps its source's mode, as master's scp transfers did: an executable
// input stays executable in the work area.
func TestStagedFileKeepsItsMode(t *testing.T) {
	f := newFixture(t)
	f.product("script", "/data/run.sh", datamodel.DataStorageTypeSCP, "stor1", true)
	f.mem.Bucket(storageHost).PutMode("/data/run.sh", []byte("#!/bin/sh\n"), 0o755)
	id := f.task(newTask(model.StageIn, model.StrategyRelay, "script", "/data/run.sh", workDir+"run.sh", false))
	if err := f.run(id); err != nil {
		t.Fatalf("copyData: %v", err)
	}
	if got := f.mem.Bucket(workHost).Mode(workDir + "run.sh"); got != 0o755 {
		t.Errorf("staged file mode = %o, want 0755", got)
	}
}

// A stage-out whose output is not in the work area yet is retried, as master did; a
// stage-in whose storage file is missing still fails at once.
func TestMissingOutputIsRetried(t *testing.T) {
	f := newFixture(t)
	f.product("out", "/data/out.txt", datamodel.DataStorageTypeSCP, "stor1", true)
	out := f.task(newTask(model.StageOut, model.StrategyRelay, "out", "/data/out.txt", workDir+"out.txt", false))
	err := f.run(out)
	if !errors.Is(err, storage.ErrNotFound) || !workflow.CanRetry(permanentUnlessTransient(err)) {
		t.Errorf("stage-out of a missing output = %v, want a retried not-found", err)
	}

	f.product("dir", "/data/logs/", datamodel.DataStorageTypeSCP, "stor1", false)
	dir := f.task(newTask(model.StageOut, model.StrategyRelay, "dir", "/data/logs/", workDir+"logs/", true))
	if err := f.run(dir); err == nil || !workflow.CanRetry(permanentUnlessTransient(err)) {
		t.Errorf("stage-out of a missing output directory = %v, want it retried", err)
	}

	f.product("in", "/data/gone.txt", datamodel.DataStorageTypeSCP, "stor1", true)
	in := f.task(newTask(model.StageIn, model.StrategyRelay, "in", "/data/gone.txt", workDir+"in.txt", false))
	if err := f.run(in); workflow.CanRetry(permanentUnlessTransient(err)) {
		t.Errorf("stage-in of a missing storage file = %v, want it permanent", err)
	}
}

// A launched task re-derived from edited columns writes where the edit points, and does
// not record the transfer on the product it no longer writes.
func TestReshapedTaskRunsWhereTheEditPoints(t *testing.T) {
	f := newFixture(t)
	f.product("out", "/data/out.txt", datamodel.DataStorageTypeSCP, "stor1", true)
	f.mem.Bucket(workHost).Put(workDir+"out.txt", []byte("result"))
	task := newTask(model.StageOut, model.StrategyRelay, "out", "/data/out.txt", workDir+"out.txt", false)
	scp, hpc := datamodel.DataStorageTypeSCP, datamodel.DataStorageTypeHPC
	task.SourceDataStorageID, task.SourceDataStorageType, task.SourcePath = ptr("cfg1"), &hpc, ptr(workDir+"out.txt")
	task.DestinationDataStorageID, task.DestinationDataStorageType, task.DestinationPath = ptr("stor1"), &scp, ptr("/data/elsewhere.txt")
	task.Reshape()
	id := f.task(task)
	if err := f.run(id); err != nil {
		t.Fatalf("copyData: %v", err)
	}
	if got, _ := f.mem.Bucket(storageHost).Get("/data/elsewhere.txt"); string(got) != "result" {
		t.Errorf("edited destination holds %q", got)
	}
	if _, ok := f.mem.Bucket(storageHost).Get("/data/out.txt"); ok {
		t.Error("the product's old location was written")
	}
	var product datamodel.DataProduct
	f.gdb.First(&product, "data_id = ?", "out")
	if product.VerifiedAt != nil {
		t.Errorf("product recorded a transfer it did not receive: %+v", product)
	}
}
