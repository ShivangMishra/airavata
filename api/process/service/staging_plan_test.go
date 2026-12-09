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

package service

import (
	"testing"

	datamodel "github.com/apache/airavata/api/data/model"
	procmodel "github.com/apache/airavata/api/process/model"
)

// The previous release reads only the six old columns and knows no S3: an S3 side is
// written there as SCP, so a rolled-back binary fails on the sentinel host instead of
// reporting a stage-out it never did.
func TestWriteLegacyNamesNonSSHKindsAsSCP(t *testing.T) {
	p := &stagingPlanner{configID: "cfg1"}
	for _, tc := range []struct {
		typ  datamodel.DataStorageType
		want datamodel.DataStorageType
	}{
		{datamodel.DataStorageTypeS3, datamodel.DataStorageTypeSCP},
	} {
		out := &procmodel.DataStagingTask{}
		p.writeLegacy(out, procmodel.StageOut, tc.typ, "stor1", "runs/result.csv", "/scratch/p1/result.csv")
		if *out.DestinationDataStorageType != tc.want || *out.DestinationDataStorageID != "stor1" ||
			*out.SourceDataStorageType != datamodel.DataStorageTypeHPC || *out.SourceDataStorageID != "cfg1" {
			t.Errorf("%s stage-out: %s %s ← %s %s", tc.typ, *out.DestinationDataStorageType, *out.DestinationDataStorageID,
				*out.SourceDataStorageType, *out.SourceDataStorageID)
		}
		in := &procmodel.DataStagingTask{}
		p.writeLegacy(in, procmodel.StageIn, tc.typ, "stor1", "runs/in.csv", "/scratch/p1/in.csv")
		if *in.SourceDataStorageType != tc.want || *in.DestinationDataStorageType != datamodel.DataStorageTypeHPC {
			t.Errorf("%s stage-in: source type %s", tc.typ, *in.SourceDataStorageType)
		}
	}
}
