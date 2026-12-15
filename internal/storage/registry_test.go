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
	"testing"

	"github.com/apache/airavata/internal/storage"
)

// Empty and "." segments are collapsed only where the rules say, and refused elsewhere.
func TestCleanPathCollapsesSegmentsOnlyWhereTheRulesSay(t *testing.T) {
	host := storage.PathRules{AllowAbsolute: true, CollapseSegments: true}
	for in, want := range map[string]string{
		"a//b/./c":  "a/b/c",
		"/x/./y//":  "/x/y/",
		"./a":       "a",
		"/./":       "/",
		"plain/key": "plain/key",
	} {
		if got, err := storage.CleanPath(in, host); err != nil || got != want {
			t.Errorf("CleanPath(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, in := range []string{"./", "a/../b"} {
		if _, err := storage.CleanPath(in, host); storage.Classify(err) != storage.ErrInvalid {
			t.Errorf("CleanPath(%q) = %v, want an invalid error", in, err)
		}
	}
	for _, in := range []string{"a//b", "a/./b"} {
		if _, err := storage.CleanPath(in, storage.PathRules{}); storage.Classify(err) != storage.ErrInvalid {
			t.Errorf("CleanPath(%q) without collapsing = %v, want an invalid error", in, err)
		}
	}
}
