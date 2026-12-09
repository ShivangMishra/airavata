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

// 0023 backfills SCP config and HPC compute_config_id, keeps the legacy columns
// nullable, and its CHECKs allow at most one credential and only a matching config id.
func TestDataStorageKindsMigration(t *testing.T) {
	gdb := openPostgres(t, "airavata_storagekinds")
	ctx := context.Background()
	all := db.Migrations()
	before := 0
	for i, m := range all {
		if m.Version < 23 {
			before = i + 1
		}
	}
	if _, err := db.NewMigrator(gdb, all[:before]).Up(ctx); err != nil {
		t.Fatalf("up to 0022: %v", err)
	}
	for _, s := range []string{
		`INSERT INTO users (user_id, created_at) VALUES ('alice', 1)`,
		`INSERT INTO ssh_credentials (ssh_credential_id, ssh_credential_name, public_key, private_key, is_certificate, full_interactive, owner_id)
		 VALUES ('key1', 'k', 'pub', 'priv', false, false, 'alice')`,
		`INSERT INTO scp_data_storages (data_id, host_name, port, login_user, ssh_credential_id) VALUES ('stor1', 'h.example.edu', 2222, 'runner', 'key1')`,
		`INSERT INTO scp_data_storages (data_id, host_name) VALUES ('nokey', 'n.example.edu')`,
		`INSERT INTO slurm_cluster_configs (slurm_cluster_config_id, login_user, work_root) VALUES ('cfg1', 'u', '/w')`,
		`INSERT INTO data_products (data_id, is_file, created_at, data_storage_id, data_storage_type) VALUES
		   ('onstorage', true, 1, 'stor1', 'SCP'), ('inplace', true, 1, 'cfg1', 'HPC'), ('orphan', true, 1, 'gone', 'HPC')`,
	} {
		if err := gdb.Exec(s).Error; err != nil {
			t.Fatalf("seed: %v\n%s", err, s)
		}
	}
	if _, err := db.NewMigrator(gdb, all).Up(ctx); err != nil {
		t.Fatalf("0023: %v", err)
	}

	type storage struct {
		DataID string  `gorm:"column:data_id"`
		Kind   string  `gorm:"column:kind"`
		Config *string `gorm:"column:config"`
	}
	var storages []storage
	if err := gdb.Raw(`SELECT data_id, kind, config FROM scp_data_storages ORDER BY data_id`).Scan(&storages).Error; err != nil || len(storages) != 2 {
		t.Fatalf("storages after 0023 = %+v, %v; want 2", storages, err)
	}
	want := map[string]string{
		"nokey": `{"host": "n.example.edu"}`,
		"stor1": `{"host": "h.example.edu", "port": 2222, "loginUser": "runner"}`,
	}
	for _, s := range storages {
		if s.Kind != "SCP" || s.Config == nil || *s.Config != want[s.DataID] {
			t.Errorf("storage %s = %s %v, want SCP %s", s.DataID, s.Kind, s.Config, want[s.DataID])
		}
	}

	type product struct {
		DataID          string  `gorm:"column:data_id"`
		ComputeConfigID *string `gorm:"column:compute_config_id"`
	}
	var products []product
	if err := gdb.Raw(`SELECT data_id, compute_config_id FROM data_products`).Scan(&products).Error; err != nil || len(products) != 3 {
		t.Fatalf("products after 0023 = %+v, %v; want 3", products, err)
	}
	for _, p := range products {
		got := "<nil>"
		if p.ComputeConfigID != nil {
			got = *p.ComputeConfigID
		}
		if wantID := map[string]string{"onstorage": "<nil>", "inplace": "cfg1", "orphan": "<nil>"}[p.DataID]; got != wantID {
			t.Errorf("product %s compute_config_id = %s, want %s", p.DataID, got, wantID)
		}
	}

	// The previous release inserts storages and HPC products without the new columns.
	for _, s := range []string{
		`INSERT INTO scp_data_storages (data_id, host_name, port, login_user) VALUES ('n1', 'h', 22, 'u')`,
		`INSERT INTO data_products (data_id, is_file, created_at, data_storage_id, data_storage_type) VALUES ('n1hpc', true, 1, 'cfg1', 'HPC')`,
	} {
		if err := gdb.Exec(s).Error; err != nil {
			t.Errorf("previous-release insert: %v\n%s", err, s)
		}
	}
	for _, s := range []string{
		`INSERT INTO credentials (credential_id, credential_name, kind, secret, owner_id, created_at, updated_at) VALUES ('c1', 'c', 'AWS_ACCESS_KEY', '{}', 'alice', 1, 1)`,
		`INSERT INTO scp_data_storages (data_id, kind, credential_id, anonymous) VALUES ('s3', 'S3', 'c1', false)`,
		`INSERT INTO scp_data_storages (data_id, kind, anonymous) VALUES ('open', 'S3', true)`,
	} {
		if err := gdb.Exec(s).Error; err != nil {
			t.Fatalf("valid insert: %v\n%s", err, s)
		}
	}
	for _, s := range []string{
		`INSERT INTO scp_data_storages (data_id, kind, credential_id, anonymous) VALUES ('two', 'S3', 'c1', true)`,
		`INSERT INTO scp_data_storages (data_id, ssh_credential_id, credential_id) VALUES ('two2', 'key1', 'c1')`,
		`INSERT INTO data_products (data_id, is_file, created_at, data_storage_id, data_storage_type, compute_config_id) VALUES ('bad', true, 1, 'stor1', 'SCP', 'cfg1')`,
	} {
		if err := gdb.Exec(s).Error; err == nil {
			t.Errorf("CHECK accepted: %s", s)
		}
	}

	var notNull []string
	if err := gdb.Raw(`SELECT table_name || '.' || column_name FROM information_schema.columns
		WHERE table_schema = current_schema() AND is_nullable = 'NO' AND (
		  (table_name = 'scp_data_storages' AND column_name IN ('host_name','port','login_user','ssh_credential_id','config','credential_id'))
		  OR (table_name = 'data_products' AND column_name IN ('data_storage_id','data_storage_type','compute_config_id')))`).Scan(&notNull).Error; err != nil {
		t.Fatalf("read nullability: %v", err)
	}
	if len(notNull) != 0 {
		t.Errorf("columns %v became NOT NULL; they must stay nullable until the contract release", notNull)
	}
}
