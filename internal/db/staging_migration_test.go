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

package db_test

import (
	"context"
	"testing"

	"github.com/apache/airavata/internal/db"
)

// The staging-model migration backfills the new columns from the six old ones, and
// leaves the old ones nullable so the previous release keeps writing them.
func TestStagingModelMigrationBackfills(t *testing.T) {
	gdb := openPostgres(t, "airavata_stagingmig")
	ctx := context.Background()

	all := db.Migrations()
	before := 0
	for i, m := range all {
		if m.Version < 22 {
			before = i + 1
		}
	}
	if _, err := db.NewMigrator(gdb, all[:before]).Up(ctx); err != nil {
		t.Fatalf("up to 0021: %v", err)
	}
	for _, s := range []string{
		`INSERT INTO users (user_id, created_at) VALUES ('alice', 1)`,
		`INSERT INTO scp_data_storages (data_id) VALUES ('stor1')`,
		`INSERT INTO processes (process_id, user_id) VALUES ('p1', 'alice')`,
		`INSERT INTO data_staging_tasks (task_id, process_id, source_data_storage_id, source_data_storage_type, destination_data_storage_id, destination_data_storage_type, source_path, destination_path)
		 VALUES ('in', 'p1', 'stor1', 'SCP', 'cfg1', 'HPC', '/data/in.txt', '/work/p1/in'),
		        ('out', 'p1', 'cfg1', 'HPC', 'stor1', 'SCP', '/work/p1/out', '/data/out.txt'),
		        ('gone', 'p1', 'cfg1', 'HPC', 'deleted-storage', 'SCP', '/work/p1/x', '/data/x'),
		        ('inplace', 'p1', 'cfg1', 'HPC', 'cfg1', 'HPC', '/work/p1/tracked', '/work/p1/tracked'),
		        ('hpcin', 'p1', 'cfg0', 'HPC', 'cfg1', 'HPC', '/work/p0/model.pdb', '/work/p1/model.pdb')`,
	} {
		if err := gdb.Exec(s).Error; err != nil {
			t.Fatalf("seed: %v\n%s", err, s)
		}
	}
	if _, err := db.NewMigrator(gdb, all).Up(ctx); err != nil {
		t.Fatalf("0022: %v", err)
	}

	type row struct {
		TaskID      string  `gorm:"column:task_id"`
		Direction   string  `gorm:"column:direction"`
		Strategy    string  `gorm:"column:strategy"`
		StorageID   *string `gorm:"column:data_storage_id"`
		StoragePath string  `gorm:"column:storage_path"`
		ComputePath string  `gorm:"column:compute_path"`
	}
	var rows []row
	if err := gdb.Raw(`SELECT task_id, direction, strategy, data_storage_id, storage_path, compute_path FROM data_staging_tasks`).Scan(&rows).Error; err != nil || len(rows) != 5 {
		t.Fatalf("read: %d rows, %v; want 5", len(rows), err)
	}
	str := func(p *string) string {
		if p == nil {
			return "<nil>"
		}
		return *p
	}
	want := map[string]string{
		"in":      "STAGE_IN RELAY stor1 /data/in.txt /work/p1/in",
		"out":     "STAGE_OUT RELAY stor1 /data/out.txt /work/p1/out",
		"gone":    "STAGE_OUT RELAY <nil> /data/x /work/p1/x",
		"inplace": "STAGE_OUT IN_PLACE <nil> /work/p1/tracked /work/p1/tracked",
		"hpcin":   "STAGE_IN RELAY <nil> /work/p0/model.pdb /work/p1/model.pdb",
	}
	for _, r := range rows {
		got := r.Direction + " " + r.Strategy + " " + str(r.StorageID) + " " + r.StoragePath + " " + r.ComputePath
		if got != want[r.TaskID] {
			t.Errorf("task %s = %q, want %q", r.TaskID, got, want[r.TaskID])
		}
	}

	var notNull []string
	if err := gdb.Raw(`SELECT column_name FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = 'data_staging_tasks' AND is_nullable = 'NO'
		AND column_name IN ('source_data_storage_id','source_data_storage_type','destination_data_storage_id',
		                    'destination_data_storage_type','source_path','destination_path')`).Scan(&notNull).Error; err != nil {
		t.Fatalf("read nullability: %v", err)
	}
	if len(notNull) != 0 {
		t.Errorf("old staging columns %v became NOT NULL; the previous release still writes them", notNull)
	}
}
