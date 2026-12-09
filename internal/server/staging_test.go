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

package server_test

import (
	"context"
	"net/http"
	"strings"
	"testing"

	datamodel "github.com/apache/airavata/api/data/model"
	procmodel "github.com/apache/airavata/api/process/model"
	"github.com/apache/airavata/internal/ptr"
)

type launchedRun struct {
	processID, configID     string
	fileProduct, dirProduct string
	listProducts            []string
	tasks                   map[string][]procmodel.DataStagingTask
}

// launchStagingRun launches a run with every kind of data mapping and returns the
// staging tasks launch planned, by mapping name. Launch itself ends without a workflow
// backend in tests; the tasks are planned before that.
func (h *harness) launchStagingRun() launchedRun {
	h.t.Helper()
	return h.launchStagingRunUnder("")
}

// launchStagingRunUnder is launchStagingRun with the run's baseWorkDir set, when not empty.
func (h *harness) launchStagingRunUnder(baseWorkDir string) launchedRun {
	h.t.Helper()
	configID, clusterID := h.seedClusterConfig(tokenAlice, "stage")
	tmpl := h.mustDo(http.MethodPost, "/api/v1/application-templates", tokenAdmin, map[string]any{
		"templateName": "stage",
		"inputs": []any{
			map[string]any{"inputName": "sequence", "inputType": "FILE"},
			map[string]any{"inputName": "refs", "inputType": "FILE_LIST"},
			map[string]any{"inputName": "db", "inputType": "DIRECTORY"},
		},
		"outputs": []any{
			map[string]any{"outputName": "model.pdb", "outputType": "FILE"},
			map[string]any{"outputName": "logs", "outputType": "DIRECTORY"},
		},
	}, http.StatusCreated)
	deployment := h.mustDo(http.MethodPost, "/api/v1/slurm-deployments", tokenAdmin, map[string]any{
		"templateId": tmpl["templateId"], "slurmRunSection": "run", "slurmClusterId": clusterID,
		"defaultBatchJobConfig": map[string]any{"wallTimeMinutes": 60, "allocation": "DEFAULT"},
	}, http.StatusCreated)

	storageID, fileProduct := h.seedProduct("seq", tokenAlice)
	product := func(name string, isFile bool) string {
		out := h.mustDo(http.MethodPost, "/api/v1/data-products", tokenAlice, map[string]any{
			"dataName": name, "isFile": isFile, "path": "/data/" + name, "dataStorageId": storageID,
		}, http.StatusCreated)
		return out["dataId"].(string)
	}
	a, b := product("a.fa", true), product("b.fa", true)
	dir := product("db", false)
	logs := product("logs", false)

	ids := map[string]string{}
	for _, in := range tmpl["inputs"].([]any) {
		m := in.(map[string]any)
		ids[m["inputName"].(string)] = m["inputId"].(string)
	}
	for _, out := range tmpl["outputs"].([]any) {
		m := out.(map[string]any)
		ids[m["outputName"].(string)] = m["outputId"].(string)
	}
	batch := map[string]any{
		"deploymentId": deployment["deploymentId"], "slurmClusterConfigId": configID,
		"batchJobConfig": map[string]any{"wallTimeMinutes": 10, "allocation": "A"},
		"inputMappings": []any{
			map[string]any{"templateInputId": ids["sequence"], "value": fileProduct},
			map[string]any{"templateInputId": ids["refs"], "value": `{"values": ["` + a + `", "` + b + `"]}`},
			map[string]any{"templateInputId": ids["db"], "value": dir},
		},
		"outputMappings": []any{
			map[string]any{"templateOutputId": ids["model.pdb"], "value": "TRACK_IN_PLACE"},
			map[string]any{"templateOutputId": ids["logs"], "value": logs},
		},
	}
	if baseWorkDir != "" {
		batch["baseWorkDir"] = baseWorkDir
	}
	proc := h.mustDo(http.MethodPost, "/api/v1/processes", tokenAlice, map[string]any{
		"processType": "BATCH_JOB", "batchProcess": batch,
	}, http.StatusCreated)
	processID := proc["processId"].(string)
	h.do(http.MethodPost, "/api/v1/processes/"+processID+"/launch", tokenAlice, nil)

	byMapping := map[string]string{}
	for _, m := range proc["batchProcess"].(map[string]any)["inputMappings"].([]any) {
		mm := m.(map[string]any)
		for name, id := range ids {
			if mm["templateInputId"] == id {
				byMapping[mm["templateInputMappingId"].(string)] = name
			}
		}
	}
	for _, m := range proc["batchProcess"].(map[string]any)["outputMappings"].([]any) {
		mm := m.(map[string]any)
		for name, id := range ids {
			if mm["templateOutputId"] == id {
				byMapping[mm["templateOutputMappingId"].(string)] = name
			}
		}
	}
	var tasks []procmodel.DataStagingTask
	if err := h.db.Where("process_id = ?", processID).Order("compute_path").Find(&tasks).Error; err != nil {
		h.t.Fatalf("read tasks: %v", err)
	}
	run := launchedRun{processID: processID, configID: configID, fileProduct: fileProduct, dirProduct: dir,
		listProducts: []string{a, b}, tasks: map[string][]procmodel.DataStagingTask{}}
	for _, task := range tasks {
		if task.MappingID == nil {
			h.t.Fatalf("task %s names no mapping", task.ID)
		}
		run.tasks[byMapping[*task.MappingID]] = append(run.tasks[byMapping[*task.MappingID]], task)
	}
	return run
}

func str(p *string) string {
	if p == nil {
		return "<nil>"
	}
	return *p
}

// Launch plans one staging task per (mapping, product), records the strategy and a
// display URI, and still writes the columns the previous release executes.
func TestLaunchPlansOneStagingTaskPerMappingAndProduct(t *testing.T) {
	h := newHarness(t)
	run := h.launchStagingRun()
	work := "/scratch/runner/" + run.processID + "/"

	seq := run.tasks["sequence"]
	if len(seq) != 1 {
		t.Fatalf("sequence tasks = %d, want 1", len(seq))
	}
	s := seq[0]
	if str(s.ComputePath) != work+"sequence" || str(s.StoragePath) != "/scratch/seq" || s.IsDirectory ||
		*s.Direction != procmodel.StageIn || *s.Strategy != procmodel.StrategyRelay ||
		str(s.DataProductID) != run.fileProduct || str(s.StorageURI) != "scp://runner@seq.example.edu/scratch/seq" {
		t.Errorf("FILE input task = %+v", s)
	}
	if str(s.SourcePath) != "/scratch/seq" || str(s.DestinationPath) != work+"sequence" ||
		string(*s.SourceDataStorageType) != "SCP" || string(*s.DestinationDataStorageType) != "HPC" ||
		str(s.DestinationDataStorageID) != run.configID {
		t.Errorf("FILE input task's previous-release columns = %+v", s)
	}

	refs := run.tasks["refs"]
	if len(refs) != 2 || str(refs[0].ComputePath) != work+"refs/0-a.fa" || str(refs[1].ComputePath) != work+"refs/1-b.fa" {
		t.Errorf("FILE_LIST tasks = %+v, want one per product at <index>-<basename>", refs)
	}

	db := run.tasks["db"]
	if len(db) != 1 || !db[0].IsDirectory || str(db[0].ComputePath) != work+"db/" || str(db[0].StoragePath) != "/data/db/" {
		t.Errorf("DIRECTORY input task = %+v", db)
	}

	model := run.tasks["model.pdb"]
	if len(model) != 1 || *model[0].Strategy != procmodel.StrategyInPlace || model[0].DataStorageID != nil ||
		str(model[0].ComputePath) != work+"model.pdb" || model[0].DataProductID == nil {
		t.Errorf("TRACK_IN_PLACE task = %+v", model)
	}
	if !strings.HasPrefix(str(model[0].SourcePath), work) || str(model[0].SourcePath) != str(model[0].DestinationPath) {
		t.Errorf("in-place task's previous-release columns = %+v; want the same HPC path on both sides", model[0])
	}

	logs := run.tasks["logs"]
	if len(logs) != 1 || *logs[0].Direction != procmodel.StageOut || !logs[0].IsDirectory || str(logs[0].ComputePath) != work+"logs/" {
		t.Errorf("DIRECTORY output task = %+v", logs)
	}
}

// setProcessStatus appends a status to a process, as the workflows do.
func (h *harness) setProcessStatus(processID string, status procmodel.ProcessStatusType) {
	h.t.Helper()
	row := &procmodel.ProcessStatus{ProcessID: &processID, Status: &status}
	if err := h.db.Create(row).Error; err != nil {
		h.t.Fatalf("record status: %v", err)
	}
}

// A work root ending in "/" or holding a "." segment, which earlier releases accepted,
// still gives a clean work directory for every task and the submission.
func TestWorkRootIsCleanedAtLaunch(t *testing.T) {
	for _, root := range []string{"/scratch/u/", "/scratch/./u", "/scratch//u"} {
		h := newHarness(t)
		run := h.launchStagingRunUnder(root)
		work := "/scratch/u/" + run.processID + "/"
		if len(run.tasks) == 0 {
			t.Fatalf("root %q: launch planned no tasks", root)
		}
		for name, tasks := range run.tasks {
			for _, task := range tasks {
				if !strings.HasPrefix(str(task.ComputePath), work) {
					t.Errorf("root %q: %s task compute path = %q, want under %s", root, name, str(task.ComputePath), work)
				}
			}
		}
		var sub procmodel.JobSubmissionTask
		if err := h.db.First(&sub, "process_id = ?", run.processID).Error; err != nil {
			t.Fatalf("root %q: submission task: %v", root, err)
		}
		if str(sub.WorkingDir) != strings.TrimSuffix(work, "/") {
			t.Errorf("root %q: working dir = %q", root, str(sub.WorkingDir))
		}
	}
}

// A product a live run stages cannot be deleted; once the run has finished it can, and
// the task keeps the path and URI it staged.
func TestDeletingAProductInUseByALiveRunIsRefused(t *testing.T) {
	h := newHarness(t)
	run := h.launchStagingRun()

	for _, live := range []procmodel.ProcessStatusType{procmodel.ProcessStatusTypeSubmitted, procmodel.ProcessStatusTypeRunning} {
		h.setProcessStatus(run.processID, live)
		h.mustDo(http.MethodDelete, "/api/v1/data-products/"+run.fileProduct, tokenAlice, nil, http.StatusConflict)
	}

	h.setProcessStatus(run.processID, procmodel.ProcessStatusTypeCompleted)
	h.mustDo(http.MethodDelete, "/api/v1/data-products/"+run.fileProduct, tokenAlice, nil, http.StatusNoContent)

	var task procmodel.DataStagingTask
	if err := h.db.First(&task, "task_id = ?", run.tasks["sequence"][0].ID).Error; err != nil {
		t.Fatalf("task after product deletion: %v", err)
	}
	if task.DataProductID != nil || str(task.StoragePath) != "/scratch/seq" || task.StorageURI == nil {
		t.Errorf("task after deletion = %+v; want no product id but its path and URI kept", task)
	}
}

// A run whose workflow never started is FAILED and no longer holds its products: they can be deleted.
func TestProductsOfAFailedRunCanBeDeleted(t *testing.T) {
	h := newHarness(t)
	run := h.launchStagingRun()

	process := h.mustDo(http.MethodGet, "/api/v1/processes/"+run.processID, tokenAlice, nil, http.StatusOK)
	statusID, _ := process["lastStatusId"].(string)
	last := h.mustDo(http.MethodGet, "/api/v1/processes/"+run.processID+"/statuses/"+statusID, tokenAlice, nil, http.StatusOK)
	if last["status"] != string(procmodel.ProcessStatusTypeFailed) {
		t.Fatalf("status after a launch whose workflow could not start = %v, want FAILED", last["status"])
	}
	h.mustDo(http.MethodDelete, "/api/v1/data-products/"+run.fileProduct, tokenAlice, nil, http.StatusNoContent)
}

// A launch whose workflow could not start records it FAILED, so the run can be retried.
func TestALaunchThatCouldNotStartCanBeRetried(t *testing.T) {
	h := newHarness(t)
	run := h.launchStagingRun()

	workflows := h.list("/api/v1/processes/"+run.processID+"/workflows", tokenAlice)
	if len(workflows) != 1 || workflows[0]["workflowType"] != "BATCH_JOB_SUBMISSION" || workflows[0]["status"] != "FAILED" {
		t.Fatalf("workflows after a launch that could not start = %v, want one FAILED submission", workflows)
	}
	// Retry gets past its conflicts and starts a new workflow, which fails here for want of a backend.
	if rec := h.do(http.MethodPost, "/api/v1/processes/"+run.processID+"/retry", tokenAlice, nil); rec.Code == http.StatusConflict {
		t.Fatalf("retry after a failed start: status = 409, body %s", rec.Body)
	}
	if workflows = h.list("/api/v1/processes/"+run.processID+"/workflows", tokenAlice); len(workflows) != 2 {
		t.Errorf("workflows after retry = %v, want the failed start and its retry", workflows)
	}
}

// A product tracked in place is reached through its cluster config's work area.
func TestInPlaceProductIsDownloadable(t *testing.T) {
	h := newHarness(t)
	run := h.launchStagingRun()
	fake := h.withFakeTransport()
	productID := str(run.tasks["model.pdb"][0].DataProductID)
	path := str(run.tasks["model.pdb"][0].ComputePath)
	fake.put(path, "ATOM")

	rec := h.download(productID, tokenAlice)
	if rec.Code != http.StatusOK || rec.Body.String() != "ATOM" {
		t.Fatalf("download of an in-place product: %d %q", rec.Code, rec.Body.String())
	}
	if len(fake.opened) != 1 || fake.opened[0].Host != "stage.example.edu" {
		t.Errorf("opened %+v, want the cluster's head node", fake.opened)
	}
	if rec := h.download(productID, tokenBob); rec.Code != http.StatusForbidden {
		t.Errorf("stranger download of an in-place product: status = %d, want 403", rec.Code)
	}
}

// A staging task created through the API runs with its storages' owners' credentials, so
// it may name only what the caller can read (source) or write (destination), and no
// cluster config but its process's own.
func TestStagingTaskNamesOnlyWhatTheCallerMayUse(t *testing.T) {
	h := newHarness(t)
	processID := h.seedProcess("bob-run", tokenBob)
	proc := h.mustDo(http.MethodGet, "/api/v1/processes/"+processID, tokenBob, nil, http.StatusOK)
	ownConfig := proc["batchProcess"].(map[string]any)["slurmClusterConfigId"].(string)
	_, alices := h.seedStorage("alice-lab", tokenAlice)
	_, bobs := h.seedStorage("bob-lab", tokenBob)
	aliceConfig, _ := h.seedClusterConfig(tokenAlice, "alice-hpc")
	path := "/api/v1/processes/" + processID + "/data-staging-tasks"

	task := func(srcType, srcID, dstType, dstID string) map[string]any {
		return map[string]any{
			"sourceDataStorageType": srcType, "sourceDataStorageId": srcID, "sourcePath": "/data/x",
			"destinationDataStorageType": dstType, "destinationDataStorageId": dstID, "destinationPath": "/scratch/x",
		}
	}
	h.mustDo(http.MethodPost, path, tokenBob, task("HPC", ownConfig, "SCP", alices), http.StatusForbidden)
	h.mustDo(http.MethodPost, path, tokenBob, task("SCP", alices, "HPC", ownConfig), http.StatusForbidden)
	h.mustDo(http.MethodPost, path, tokenBob, task("SCP", bobs, "HPC", aliceConfig), http.StatusForbidden)
	created := h.mustDo(http.MethodPost, path, tokenBob, task("SCP", bobs, "HPC", ownConfig), http.StatusCreated)

	h.shareStorageWithUser(alices, "bob", "READ", tokenAlice)
	h.mustDo(http.MethodPost, path, tokenBob, task("SCP", alices, "HPC", ownConfig), http.StatusCreated)
	h.mustDo(http.MethodPut, path+"/"+created["taskId"].(string), tokenBob, task("HPC", ownConfig, "SCP", alices), http.StatusForbidden)

	// Nothing Bob was refused holds Alice's storage: she can still delete it once her share is gone.
	h.mustDo(http.MethodDelete, "/api/v1/scp-data-storages/"+alices, tokenAlice, nil, http.StatusNoContent)
}

// launchOneFile launches a run whose template has one FILE input and one FILE output,
// mapped to the given values, and returns the launch response and the tasks it planned.
func (h *harness) launchOneFile(token, name, input, output string) (int, []procmodel.DataStagingTask) {
	h.t.Helper()
	return h.launchOneFileNamed(token, name, "in", "out", input, output)
}

// launchOneFileNamed is launchOneFile with the template's input and output named.
func (h *harness) launchOneFileNamed(token, name, inName, outName, input, output string) (int, []procmodel.DataStagingTask) {
	h.t.Helper()
	return h.launchAs(token, h.createOneFile(token, name, inName, outName, input, output))
}

// launchAs launches processID with token and returns the status and the staging tasks saved.
func (h *harness) launchAs(token, processID string) (int, []procmodel.DataStagingTask) {
	h.t.Helper()
	rec := h.do(http.MethodPost, "/api/v1/processes/"+processID+"/launch", token, nil)
	var tasks []procmodel.DataStagingTask
	if err := h.db.Where("process_id = ?", processID).Order("direction").Find(&tasks).Error; err != nil {
		h.t.Fatalf("read tasks: %v", err)
	}
	return rec.Code, tasks
}

// createOneFile creates, as the caller of token, a run with one FILE input and one FILE output.
func (h *harness) createOneFile(token, name, inName, outName, input, output string) string {
	h.t.Helper()
	configID, clusterID := h.seedClusterConfig(token, name)
	tmpl := h.mustDo(http.MethodPost, "/api/v1/application-templates", tokenAdmin, map[string]any{
		"templateName": name,
		"inputs":       []any{map[string]any{"inputName": inName, "inputType": "FILE"}},
		"outputs":      []any{map[string]any{"outputName": outName, "outputType": "FILE"}},
	}, http.StatusCreated)
	deployment := h.mustDo(http.MethodPost, "/api/v1/slurm-deployments", tokenAdmin, map[string]any{
		"templateId": tmpl["templateId"], "slurmRunSection": "run", "slurmClusterId": clusterID,
		"defaultBatchJobConfig": map[string]any{"wallTimeMinutes": 60, "allocation": "DEFAULT"},
	}, http.StatusCreated)
	proc := h.mustDo(http.MethodPost, "/api/v1/processes", token, map[string]any{
		"processType": "BATCH_JOB", "batchProcess": map[string]any{
			"deploymentId": deployment["deploymentId"], "slurmClusterConfigId": configID,
			"batchJobConfig": map[string]any{"wallTimeMinutes": 10, "allocation": "A"},
			"inputMappings": []any{map[string]any{
				"templateInputId": tmpl["inputs"].([]any)[0].(map[string]any)["inputId"], "value": input}},
			"outputMappings": []any{map[string]any{
				"templateOutputId": tmpl["outputs"].([]any)[0].(map[string]any)["outputId"], "value": output}},
		},
	}, http.StatusCreated)
	return proc["processId"].(string)
}

// An earlier run's in-place output can be staged into, and out to, a later run.
func TestInPlaceProductStagesIntoALaterRun(t *testing.T) {
	h := newHarness(t)
	first := h.launchStagingRun()
	inPlace := str(first.tasks["model.pdb"][0].DataProductID)
	clusterPath := str(first.tasks["model.pdb"][0].ComputePath)

	code, tasks := h.launchOneFile(tokenAlice, "reuse", inPlace, inPlace)
	if len(tasks) != 2 {
		t.Fatalf("launch: status %d, %d tasks, want one stage-in and one stage-out", code, len(tasks))
	}
	want := "scp://runner@stage.example.edu" + clusterPath
	for _, task := range tasks {
		if str(task.DataProductID) != inPlace || str(task.StoragePath) != clusterPath ||
			str(task.StorageURI) != want || task.DataStorageID != nil {
			t.Errorf("%s task = %+v, want the cluster file %s", *task.Direction, task, want)
		}
	}
}

// A run's output overwrites its product, so READ on the product is not enough to map it.
func TestOutputProductNeedsWrite(t *testing.T) {
	h := newHarness(t)
	_, input := h.seedProduct("bob-in", tokenBob)
	_, victim := h.seedProduct("alice-result", tokenAlice)
	share := h.shareProductWithUser(victim, "bob", "READ", tokenAlice)

	code, tasks := h.launchOneFile(tokenBob, "overwrite", input, victim)
	if code != http.StatusForbidden || len(tasks) != 0 {
		t.Fatalf("launch with a READ-shared output: status %d, %d tasks; want 403 and none", code, len(tasks))
	}

	h.widenShare(victim, share, "WRITE", tokenAlice)
	code, tasks = h.launchOneFile(tokenBob, "write", input, victim)
	if len(tasks) != 2 {
		t.Fatalf("launch with a WRITE-shared output: status %d, %d tasks; want 2", code, len(tasks))
	}
}

// A retry re-checks WRITE on every output it may still write, and skips stage-outs that completed.
func TestRetryRechecksOutputWrite(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	_, input := h.seedProduct("bob-in", tokenBob)
	_, victim := h.seedProduct("alice-result", tokenAlice)
	share := h.shareProductWithUser(victim, "bob", "WRITE", tokenAlice)

	_, tasks := h.launchOneFile(tokenBob, "retry-write", input, victim)
	if len(tasks) != 2 {
		t.Fatalf("launch with a WRITE-shared output: %d tasks, want 2", len(tasks))
	}
	processID, stageOut := str(tasks[0].ProcessID), tasks[1]
	if *stageOut.Direction != procmodel.StageOut {
		t.Fatalf("second task = %s, want STAGE_OUT", *stageOut.Direction)
	}
	retry := "/api/v1/processes/" + processID + "/retry"
	fail := func(id string) {
		t.Helper()
		if _, err := h.svcs.ProcessWorkflow.Record(ctx, processID, id, "BATCH_JOB_SUBMISSION", "FAILED"); err != nil {
			t.Fatalf("record workflow: %v", err)
		}
	}
	fail("failed-1")

	h.widenShare(victim, share, "READ", tokenAlice)
	if rec := h.do(http.MethodPost, retry, tokenBob, nil); rec.Code != http.StatusForbidden {
		t.Errorf("retry after WRITE was revoked: status = %d, want 403", rec.Code)
	}

	if err := h.db.Model(&procmodel.DataStagingTask{}).Where("task_id = ?", stageOut.ID).
		Update("data_product_id", nil).Error; err != nil {
		t.Fatalf("clear product: %v", err)
	}
	if rec := h.do(http.MethodPost, retry, tokenBob, nil); rec.Code != http.StatusConflict {
		t.Errorf("retry of a stage-out naming no product: status = %d, want 409", rec.Code)
	}

	completed := procmodel.TaskStatusTypeCompleted
	if err := h.db.Create(&procmodel.TaskStatus{TaskID: stageOut.ID, TaskType: procmodel.TaskTypeDataStaging,
		ProcessID: &processID, Status: &completed, Timestamp: ptr.To(int64(1))}).Error; err != nil {
		t.Fatalf("complete stage-out: %v", err)
	}
	h.do(http.MethodPost, retry, tokenBob, nil)
	if workflows := h.list("/api/v1/processes/"+processID+"/workflows", tokenBob); len(workflows) < 2 {
		t.Errorf("retry with only a completed stage-out: workflows = %v, want a new one recorded", workflows)
	}
}

// A retry checks a staging task created through the API on its destination storage, as
// its creation did, rather than refusing it for naming no data product.
func TestRetryChecksAPIStageOutOnItsStorage(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	_, input := h.seedProduct("bob-in", tokenBob)
	_, output := h.seedProduct("bob-out", tokenBob)
	_, tasks := h.launchOneFile(tokenBob, "api-out", input, output)
	if len(tasks) != 2 {
		t.Fatalf("launch: %d tasks, want 2", len(tasks))
	}
	processID := str(tasks[0].ProcessID)
	proc := h.mustDo(http.MethodGet, "/api/v1/processes/"+processID, tokenBob, nil, http.StatusOK)
	config := proc["batchProcess"].(map[string]any)["slurmClusterConfigId"].(string)
	_, alices := h.seedStorage("alice-lab", tokenAlice)
	share := h.shareStorageWithUser(alices, "bob", "WRITE", tokenAlice)
	h.mustDo(http.MethodPost, "/api/v1/processes/"+processID+"/data-staging-tasks", tokenBob, map[string]any{
		"sourceDataStorageType": "HPC", "sourceDataStorageId": config, "sourcePath": "/work/extra.log",
		"destinationDataStorageType": "SCP", "destinationDataStorageId": alices, "destinationPath": "/lab/extra.log",
	}, http.StatusCreated)

	retry := "/api/v1/processes/" + processID + "/retry"
	workflows := func() int { return len(h.list("/api/v1/processes/"+processID+"/workflows", tokenBob)) }
	if _, err := h.svcs.ProcessWorkflow.Record(ctx, processID, "failed-1", "BATCH_JOB_SUBMISSION", "FAILED"); err != nil {
		t.Fatalf("record workflow: %v", err)
	}
	before := workflows()
	if rec := h.do(http.MethodPost, retry, tokenBob, nil); rec.Code == http.StatusConflict || workflows() != before+1 {
		t.Fatalf("retry with an API stage-out to a WRITE-shared storage: status %d, %d workflows; want it started", rec.Code, workflows())
	}

	h.mustDo(http.MethodPut, "/api/v1/data-storages/"+alices+"/shares/"+share, tokenAlice,
		map[string]any{"permission": "READ"}, http.StatusOK)
	if rec := h.do(http.MethodPost, retry, tokenBob, nil); rec.Code != http.StatusForbidden || workflows() != before+1 {
		t.Errorf("retry after storage WRITE was revoked: status %d, %d workflows; want 403 and none started", rec.Code, workflows())
	}
}

// An input or output name may be a path under the work directory, as master staged it.
func TestLaunchStagesNestedNames(t *testing.T) {
	h := newHarness(t)
	_, input := h.seedProduct("nested-in", tokenAlice)
	_, output := h.seedProduct("nested-out", tokenAlice)
	code, tasks := h.launchOneFileNamed(tokenAlice, "nested", "inputs/seq.fa", "results/out.csv", input, output)
	if len(tasks) != 2 {
		t.Fatalf("launch with nested names: status %d, %d tasks; want 2", code, len(tasks))
	}
	for _, task := range tasks {
		want := "/inputs/seq.fa"
		if *task.Direction == procmodel.StageOut {
			want = "/results/out.csv"
		}
		if !strings.HasSuffix(str(task.ComputePath), str(task.ProcessID)+want) {
			t.Errorf("%s compute path = %s, want <workDir>%s", *task.Direction, str(task.ComputePath), want)
		}
	}

	for _, bad := range []string{"../escape", "/abs", "a//b", "a/./b", "dir/"} {
		code, tasks := h.launchOneFileNamed(tokenAlice, "bad", bad, "out", input, output)
		if code != http.StatusConflict || len(tasks) != 0 {
			t.Errorf("launch with input named %q: status %d, %d tasks; want 409 and none", bad, code, len(tasks))
		}
	}
}

// An edit to a launched task's sources or destinations takes effect when it runs, as on
// master: the staging fields are re-derived from the edited columns.
func TestEditingALaunchedTaskTakesEffect(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	_, input := h.seedProduct("edit-in", tokenBob)
	_, output := h.seedProduct("alice-out", tokenAlice)
	h.shareProductWithUser(output, "bob", "WRITE", tokenAlice)
	_, tasks := h.launchOneFile(tokenBob, "edit", input, output)
	if len(tasks) != 2 {
		t.Fatalf("launch: %d tasks, want 2", len(tasks))
	}
	processID, stageIn, stageOut := str(tasks[0].ProcessID), tasks[0], tasks[1]
	path := "/api/v1/processes/" + processID + "/data-staging-tasks/"
	edit := func(task procmodel.DataStagingTask, srcPath, dstID, dstPath string, want int) {
		t.Helper()
		h.mustDo(http.MethodPut, path+task.ID, tokenBob, map[string]any{
			"sourceDataStorageType": task.SourceDataStorageType, "sourceDataStorageId": task.SourceDataStorageID, "sourcePath": srcPath,
			"destinationDataStorageType": task.DestinationDataStorageType, "destinationDataStorageId": dstID, "destinationPath": dstPath,
			"onFailure": "RETRY", "retryCount": 3, "taskOrder": task.TaskOrder,
		}, want)
	}
	reload := func(id string) procmodel.DataStagingTask {
		var out procmodel.DataStagingTask
		if err := h.db.First(&out, "task_id = ?", id).Error; err != nil {
			t.Fatalf("reload: %v", err)
		}
		return out
	}

	staged := str(stageIn.ComputePath) + ".renamed"
	edit(stageIn, str(stageIn.SourcePath), str(stageIn.DestinationDataStorageID), staged, http.StatusOK)
	if got := reload(stageIn.ID); str(got.ComputePath) != staged || *got.Direction != procmodel.StageIn ||
		str(got.MappingID) != str(stageIn.MappingID) || str(got.DataStorageID) != str(stageIn.DataStorageID) {
		t.Errorf("edited stage-in computes to %s, want %s under the same mapping", str(got.ComputePath), staged)
	}

	_, alices := h.seedStorage("alice-archive", tokenAlice)
	storageShare := h.shareStorageWithUser(alices, "bob", "WRITE", tokenAlice)
	edit(stageOut, str(stageOut.SourcePath), alices, "/archive/out", http.StatusOK)
	got := reload(stageOut.ID)
	if str(got.DataStorageID) != alices || str(got.StoragePath) != "/archive/out" || got.StorageURI != nil ||
		*got.Direction != procmodel.StageOut || str(got.DataProductID) != output {
		t.Errorf("edited stage-out writes to %s:%s (uri %v), want %s:/archive/out", str(got.DataStorageID), str(got.StoragePath), got.StorageURI, alices)
	}

	if _, err := h.svcs.ProcessWorkflow.Record(ctx, processID, "failed-1", "BATCH_JOB_SUBMISSION", "FAILED"); err != nil {
		t.Fatalf("record workflow: %v", err)
	}
	h.mustDo(http.MethodPut, "/api/v1/data-storages/"+alices+"/shares/"+storageShare, tokenAlice,
		map[string]any{"permission": "READ"}, http.StatusOK)
	if rec := h.do(http.MethodPost, "/api/v1/processes/"+processID+"/retry", tokenBob, nil); rec.Code != http.StatusForbidden {
		t.Errorf("retry of a stage-out edited onto a storage now READ-shared: status %d, want 403", rec.Code)
	}
}

// A blank optional data input is left unstaged, as the dashboard sends it; a blank
// required one is the caller's mistake (409), not a server error.
func TestLaunchSkipsBlankOptionalDataInputs(t *testing.T) {
	h := newHarness(t)
	configID, clusterID := h.seedClusterConfig(tokenAlice, "optional")
	tmpl := h.mustDo(http.MethodPost, "/api/v1/application-templates", tokenAdmin, map[string]any{
		"templateName": "optional",
		"inputs": []any{
			map[string]any{"inputName": "seq", "inputType": "FILE", "required": true},
			map[string]any{"inputName": "refs", "inputType": "FILE_LIST"},
			map[string]any{"inputName": "db", "inputType": "DIRECTORY"},
		},
		"outputs": []any{map[string]any{"outputName": "logs", "outputType": "DIRECTORY"}},
	}, http.StatusCreated)
	deployment := h.mustDo(http.MethodPost, "/api/v1/slurm-deployments", tokenAdmin, map[string]any{
		"templateId": tmpl["templateId"], "slurmRunSection": "run", "slurmClusterId": clusterID,
		"defaultBatchJobConfig": map[string]any{"wallTimeMinutes": 60, "allocation": "DEFAULT"},
	}, http.StatusCreated)
	ids := map[string]string{}
	for _, in := range tmpl["inputs"].([]any) {
		ids[in.(map[string]any)["inputName"].(string)] = in.(map[string]any)["inputId"].(string)
	}
	logsID := tmpl["outputs"].([]any)[0].(map[string]any)["outputId"]
	_, seq := h.seedProduct("optional-seq", tokenAlice)

	launch := func(seqValue any) (int, int, int) {
		t.Helper()
		proc := h.mustDo(http.MethodPost, "/api/v1/processes", tokenAlice, map[string]any{
			"processType": "BATCH_JOB", "batchProcess": map[string]any{
				"deploymentId": deployment["deploymentId"], "slurmClusterConfigId": configID,
				"batchJobConfig": map[string]any{"wallTimeMinutes": 10, "allocation": "A"},
				"inputMappings": []any{
					map[string]any{"templateInputId": ids["seq"], "value": seqValue},
					map[string]any{"templateInputId": ids["refs"], "value": nil},
					map[string]any{"templateInputId": ids["db"], "value": ""},
				},
				"outputMappings": []any{map[string]any{"templateOutputId": logsID, "value": nil}},
			},
		}, http.StatusCreated)
		rec := h.do(http.MethodPost, "/api/v1/processes/"+proc["processId"].(string)+"/launch", tokenAlice, nil)
		var staged, submissions int64
		h.db.Model(&procmodel.DataStagingTask{}).Where("process_id = ?", proc["processId"]).Count(&staged)
		h.db.Model(&procmodel.JobSubmissionTask{}).Where("process_id = ?", proc["processId"]).Count(&submissions)
		return rec.Code, int(staged), int(submissions)
	}
	// Tests have no workflow backend, so a launch that planned every task still ends in 500.
	if code, staged, submissions := launch(seq); staged != 1 || submissions != 1 {
		t.Errorf("launch with blank optional inputs: status %d, %d staging and %d submission tasks; want the FILE input staged and the job planned", code, staged, submissions)
	}
	if code, staged, _ := launch(nil); code != http.StatusConflict || staged != 0 {
		t.Errorf("launch with a blank required input: status %d, %d tasks; want 409 and none", code, staged)
	}
}

// A launch refused half-way leaves nothing behind, so the run can be launched again.
func TestARefusedLaunchSavesNothing(t *testing.T) {
	h := newHarness(t)
	configID, clusterID := h.seedClusterConfig(tokenAlice, "atomic")
	tmpl := h.mustDo(http.MethodPost, "/api/v1/application-templates", tokenAdmin, map[string]any{
		"templateName": "atomic",
		"inputs":       []any{map[string]any{"inputName": "seq", "inputType": "FILE"}},
		"outputs": []any{
			map[string]any{"outputName": "model.pdb", "outputType": "FILE"},
			map[string]any{"outputName": "logs", "outputType": "DIRECTORY"},
		},
	}, http.StatusCreated)
	deployment := h.mustDo(http.MethodPost, "/api/v1/slurm-deployments", tokenAdmin, map[string]any{
		"templateId": tmpl["templateId"], "slurmRunSection": "run", "slurmClusterId": clusterID,
		"defaultBatchJobConfig": map[string]any{"wallTimeMinutes": 60, "allocation": "DEFAULT"},
	}, http.StatusCreated)
	outputs := tmpl["outputs"].([]any)
	_, seq := h.seedProduct("atomic-seq", tokenAlice)
	proc := h.mustDo(http.MethodPost, "/api/v1/processes", tokenAlice, map[string]any{
		"processType": "BATCH_JOB", "batchProcess": map[string]any{
			"deploymentId": deployment["deploymentId"], "slurmClusterConfigId": configID,
			"batchJobConfig": map[string]any{"wallTimeMinutes": 10, "allocation": "A"},
			"inputMappings":  []any{map[string]any{"templateInputId": tmpl["inputs"].([]any)[0].(map[string]any)["inputId"], "value": seq}},
			"outputMappings": []any{
				map[string]any{"templateOutputId": outputs[0].(map[string]any)["outputId"], "value": "TRACK_IN_PLACE"},
				// A file product cannot collect a directory output, so launch refuses at the last mapping.
				map[string]any{"templateOutputId": outputs[1].(map[string]any)["outputId"], "value": seq},
			},
		},
	}, http.StatusCreated)
	processID := proc["processId"].(string)

	for attempt := 1; attempt <= 2; attempt++ {
		rec := h.do(http.MethodPost, "/api/v1/processes/"+processID+"/launch", tokenAlice, nil)
		if rec.Code != http.StatusConflict || strings.Contains(rec.Body.String(), "already been launched") {
			t.Fatalf("launch %d: %d %s; want the mapping's 409", attempt, rec.Code, rec.Body.String())
		}
	}
	var staged, submissions, inPlace, statuses int64
	h.db.Model(&procmodel.DataStagingTask{}).Where("process_id = ?", processID).Count(&staged)
	h.db.Model(&procmodel.JobSubmissionTask{}).Where("process_id = ?", processID).Count(&submissions)
	h.db.Table("data_products").Where("data_storage_type = ?", "HPC").Count(&inPlace)
	h.db.Model(&procmodel.ProcessStatus{}).Where("process_id = ? AND status = ?", processID, procmodel.ProcessStatusTypeSubmitted).Count(&statuses)
	if staged != 0 || submissions != 0 || inPlace != 0 || statuses != 0 {
		t.Errorf("after a refused launch: %d staging tasks, %d submissions, %d in-place products, %d SUBMITTED; want none",
			staged, submissions, inPlace, statuses)
	}
	var value string
	h.db.Model(&procmodel.TemplateOutputMapping{}).Where("template_output_id = ?", outputs[0].(map[string]any)["outputId"]).
		Select("value").Scan(&value)
	if value != "TRACK_IN_PLACE" {
		t.Errorf("in-place output mapping is %q after a refused launch; want TRACK_IN_PLACE", value)
	}
}

// A run may stage out to a product only where the caller or the product's owner may write
// the storage, at launch and again at retry.
func TestOutputOnAReadSharedStorageIsRefused(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	_, input := h.seedProduct("bob-in", tokenBob)
	_, alices := h.seedStorage("alice-lab", tokenAlice)
	share := h.shareStorageWithUser(alices, "bob", "READ", tokenAlice)
	output := h.mustDo(http.MethodPost, "/api/v1/data-products", tokenBob, map[string]any{
		"dataName": "out", "isFile": true, "path": "/lab/out.csv", "dataStorageId": alices,
	}, http.StatusCreated)["dataId"].(string)

	if code, tasks := h.launchOneFile(tokenBob, "read-only", input, output); code != http.StatusForbidden || len(tasks) != 0 {
		t.Fatalf("launch staging out to a READ-shared storage: status %d, %d tasks; want 403 and none", code, len(tasks))
	}

	h.mustDo(http.MethodPut, "/api/v1/data-storages/"+alices+"/shares/"+share, tokenAlice, map[string]any{"permission": "WRITE"}, http.StatusOK)
	_, tasks := h.launchOneFile(tokenBob, "read-write", input, output)
	if len(tasks) != 2 {
		t.Fatalf("launch staging out to a WRITE-shared storage: %d tasks, want 2", len(tasks))
	}
	processID := str(tasks[0].ProcessID)
	if _, err := h.svcs.ProcessWorkflow.Record(ctx, processID, "failed-1", "BATCH_JOB_SUBMISSION", "FAILED"); err != nil {
		t.Fatalf("record workflow: %v", err)
	}
	h.mustDo(http.MethodPut, "/api/v1/data-storages/"+alices+"/shares/"+share, tokenAlice, map[string]any{"permission": "READ"}, http.StatusOK)
	if rec := h.do(http.MethodPost, "/api/v1/processes/"+processID+"/retry", tokenBob, nil); rec.Code != http.StatusForbidden {
		t.Errorf("retry after storage WRITE was revoked: status %d, want 403", rec.Code)
	}
}

// A retry refuses a planned task whose product was re-pointed since launch: the task would
// still read or write the old location.
func TestRetryRefusesARepointedProduct(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	_, input := h.seedProduct("bob-in", tokenBob)
	_, output := h.seedProduct("bob-out", tokenBob)
	_, tasks := h.launchOneFile(tokenBob, "repoint", input, output)
	if len(tasks) != 2 {
		t.Fatalf("launch: %d tasks, want 2", len(tasks))
	}
	processID := str(tasks[0].ProcessID)
	if _, err := h.svcs.ProcessWorkflow.Record(ctx, processID, "failed-1", "BATCH_JOB_SUBMISSION", "FAILED"); err != nil {
		t.Fatalf("record workflow: %v", err)
	}
	retry := "/api/v1/processes/" + processID + "/retry"
	repoint := func(id, name, path string) {
		t.Helper()
		products := h.list("/api/v1/data-products/me", tokenBob)
		for _, p := range products {
			if p["dataId"] == id {
				h.mustDo(http.MethodPut, "/api/v1/data-products/"+id, tokenBob, map[string]any{
					"dataName": name, "isFile": true, "path": path, "dataStorageId": p["dataStorageId"],
				}, http.StatusOK)
			}
		}
	}
	for _, c := range []struct{ id, name, moved, back string }{
		{output, "bob-out", "/scratch/elsewhere/out", "/scratch/bob-out"},
		{input, "bob-in", "/scratch/elsewhere/in", "/scratch/bob-in"},
	} {
		repoint(c.id, c.name, c.moved)
		if rec := h.do(http.MethodPost, retry, tokenBob, nil); rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "moved") {
			t.Errorf("retry after %s was re-pointed: %d %s; want 409", c.name, rec.Code, rec.Body.String())
		}
		repoint(c.id, c.name, c.back)
	}
	before := len(h.list("/api/v1/processes/"+processID+"/workflows", tokenBob))
	h.do(http.MethodPost, retry, tokenBob, nil)
	if after := len(h.list("/api/v1/processes/"+processID+"/workflows", tokenBob)); after != before+1 {
		t.Errorf("retry with products back in place: %d workflows, want %d", after, before+1)
	}
}

// An admin launching another user's run checks data access as that user, whose
// credentials the run stages with: the admin's own reach is not lent to the run.
func TestAdminLaunchChecksDataAsTheRunsOwner(t *testing.T) {
	h := newHarness(t)
	_, bobIn := h.seedProduct("bob-in", tokenBob)
	_, bobOut := h.seedProduct("bob-out", tokenBob)
	if code, tasks := h.launchAs(tokenAdmin, h.createOneFile(tokenBob, "own", "in", "out", bobIn, bobOut)); len(tasks) != 2 {
		t.Fatalf("admin launching a run on the owner's products: status %d, %d tasks; want 2", code, len(tasks))
	}
	_, alices := h.seedProduct("alice-secret", tokenAlice)
	if code, tasks := h.launchAs(tokenAdmin, h.createOneFile(tokenBob, "foreign", "in", "out", alices, bobOut)); code != http.StatusForbidden || len(tasks) != 0 {
		t.Errorf("admin launching a run whose input its owner cannot read: status %d, %d tasks; want 403 and none", code, len(tasks))
	}
}

// Rows the previous release wrote carry only the six source/destination columns; a live
// run's such rows still hold the product and storage they name, whatever the storage kind.
func TestPreviousReleaseRowsHoldTheirProductAndStorage(t *testing.T) {
	h := newHarness(t)
	run := h.launchStagingRun()
	h.setProcessStatus(run.processID, procmodel.ProcessStatusTypeSubmitted)

	if err := h.db.Model(&procmodel.DataStagingTask{}).Where("process_id = ?", run.processID).
		Updates(map[string]any{"data_product_id": nil, "direction": nil, "data_storage_id": nil}).Error; err != nil {
		t.Fatalf("reshape tasks: %v", err)
	}
	h.mustDo(http.MethodDelete, "/api/v1/data-products/"+run.fileProduct, tokenAlice, nil, http.StatusConflict)

	_, empty := h.seedStorage("s3-like", tokenAlice)
	hpc, s3 := datamodel.DataStorageTypeHPC, datamodel.DataStorageType("S3")
	if err := h.db.Create(&procmodel.DataStagingTask{ProcessID: &run.processID,
		SourceDataStorageType: &hpc, SourceDataStorageID: &run.configID, SourcePath: ptr.To("/work/out.csv"),
		DestinationDataStorageType: &s3, DestinationDataStorageID: &empty, DestinationPath: ptr.To("out.csv")}).Error; err != nil {
		t.Fatalf("seed task: %v", err)
	}
	h.mustDo(http.MethodDelete, "/api/v1/data-storages/"+empty, tokenAlice, nil, http.StatusConflict)

	h.setProcessStatus(run.processID, procmodel.ProcessStatusTypeCompleted)
	h.mustDo(http.MethodDelete, "/api/v1/data-products/"+run.fileProduct, tokenAlice, nil, http.StatusNoContent)
	h.mustDo(http.MethodDelete, "/api/v1/data-storages/"+empty, tokenAlice, nil, http.StatusNoContent)
}

// A product tracked in place cannot be a later run's output while the run producing it
// is live: that run would record the later run's file, or delete the product mid-write.
func TestInPlaceProductOfALiveRunIsNotAnOutput(t *testing.T) {
	h := newHarness(t)
	first := h.launchStagingRun()
	inPlace := str(first.tasks["model.pdb"][0].DataProductID)
	_, input := h.seedProduct("later-in", tokenAlice)

	h.setProcessStatus(first.processID, procmodel.ProcessStatusTypeRunning)
	if code, tasks := h.launchOneFile(tokenAlice, "later", input, inPlace); code != http.StatusConflict || len(tasks) != 0 {
		t.Fatalf("launch writing a live run's in-place output: status %d, %d tasks; want 409 and none", code, len(tasks))
	}
	if _, tasks := h.launchOneFile(tokenAlice, "reader", inPlace, ""); len(tasks) != 1 {
		t.Errorf("launch reading a live run's in-place output: %d tasks, want its stage-in", len(tasks))
	}

	h.setProcessStatus(first.processID, procmodel.ProcessStatusTypeCompleted)
	if _, tasks := h.launchOneFile(tokenAlice, "after", input, inPlace); len(tasks) != 2 {
		t.Errorf("launch writing a finished run's in-place output: %d tasks, want 2", len(tasks))
	}
}
