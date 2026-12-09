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

package service_test

import (
	"context"
	"testing"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/apache/airavata/internal/auth"
	"github.com/apache/airavata/internal/db"
	"github.com/apache/airavata/internal/httpx"

	credmodel "github.com/apache/airavata/api/credentials/model"
	credrepo "github.com/apache/airavata/api/credentials/repository"
	credsvc "github.com/apache/airavata/api/credentials/service"
	datamodel "github.com/apache/airavata/api/data/model"
	iammodel "github.com/apache/airavata/api/iam/model"
)

// A storage added after the in-use count still stops the delete, as a 409 rather than a 500.
func TestCredentialDeleteRaceIsAConflict(t *testing.T) {
	gdb, err := gorm.Open(sqlite.Open("file::memory:?_pragma=foreign_keys(1)"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if err := db.AutoMigrate(gdb); err != nil {
		t.Fatalf("automigrate: %v", err)
	}
	cred := &credmodel.Credential{ID: "c1", Name: "k", Kind: "AWS_ACCESS_KEY", Secret: "x", OwnerID: "alice"}
	host, alice := "h", "alice"
	for _, row := range []any{&iammodel.User{ID: "alice", CreatedAt: 1}, cred,
		&datamodel.DataStorage{ID: "s1", HostName: &host, CredentialID: &cred.ID, OwnerID: &alice}} {
		if err := gdb.Create(row).Error; err != nil {
			t.Fatalf("seed %T: %v", row, err)
		}
	}
	// No referrers: the count sees nothing, as when a storage arrives between count and delete.
	svc := credsvc.NewCredentialService(credrepo.NewCredentialRepository(gdb), nil, nil)
	ctx := auth.WithPrincipal(context.Background(), &auth.Principal{Name: "alice"})
	if err := svc.Delete(ctx, "c1"); httpx.StatusOf(err) != 409 {
		t.Fatalf("delete of a credential in use = %v, want 409", err)
	}
}
