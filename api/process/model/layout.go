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

package model

import (
	"fmt"
	"path"
	"strings"
)

// The layout of a run's work directory. Launch plans staging tasks with these and the
// script renderer hands the same paths to the job, so the two cannot disagree.

// StagedFilePath is where a FILE input or output lives: <workDir>/<name>.
func StagedFilePath(workDir, name string) string {
	return strings.TrimSuffix(workDir, "/") + "/" + name
}

// StagedDirPath is where a DIRECTORY input or output, or a FILE_LIST output, lives:
// <workDir>/<name>/.
func StagedDirPath(workDir, name string) string {
	return StagedFilePath(workDir, name) + "/"
}

// StagedListItemPath is where one file of a FILE_LIST input lives:
// <workDir>/<name>/<index>-<basename>, so files with the same name do not collide.
func StagedListItemPath(workDir, name string, index int, productPath string) string {
	return StagedDirPath(workDir, name) + fmt.Sprintf("%d-%s", index, path.Base(productPath))
}

// ValidStagingName reports whether an input or output name is a path inside the work directory.
func ValidStagingName(name string) bool {
	if name == "" || strings.ContainsAny(name, "\x00\n\r") {
		return false
	}
	for _, seg := range strings.Split(name, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	return true
}
