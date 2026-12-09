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

import "testing"

// An SCP path may be relative: on a storage with a rootPath it must be.
func TestCleanPathLeavesSCPRootPathsToTheServer(t *testing.T) {
	for _, tc := range []struct {
		kind, path string
		isFile     bool
		want       string
		ok         bool
	}{
		{"SCP", "runs/x.csv", true, "runs/x.csv", true},
		{"SCP", "/scratch/x.csv", true, "/scratch/x.csv", true},
		{"SCP", "runs/out/", false, "runs/out", true},
		{"SCP", "", true, "", false},
		{"SCP", "runs/../x", true, "", false},
	} {
		got, err := cleanPath(tc.kind, tc.path, tc.isFile)
		if (err == nil) != tc.ok || got != tc.want {
			t.Errorf("cleanPath(%s, %q) = %q, %v; want %q, ok %v", tc.kind, tc.path, got, err, tc.want, tc.ok)
		}
	}
}
