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

package storage_test

import (
	"os/exec"
	"strings"
	"testing"
)

// The SPI and the drivers that need no SSH build without the persistence layer.
func TestStoragePackagesDoNotDependOnThePersistenceLayer(t *testing.T) {
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("no go command to list dependencies")
	}
	pkgs := []string{"storage", "storage/memstore", "storage/transfer", "storage/storagetest"}
	args := []string{"list", "-deps"}
	for _, p := range pkgs {
		args = append(args, "github.com/apache/airavata/internal/"+p)
	}
	out, err := exec.Command(gobin, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("go list: %v\n%s", err, out)
	}
	for dep := range strings.Lines(string(out)) {
		dep = strings.TrimSpace(dep)
		if strings.HasPrefix(dep, "gorm.io/") || strings.HasPrefix(dep, "github.com/apache/airavata/api/") {
			t.Errorf("a storage package depends on %s", dep)
		}
	}
}
