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
	"context"

	"github.com/apache/airavata/internal/auth"
	"github.com/apache/airavata/internal/httpx"

	model "github.com/apache/airavata/api/data/model"
	sharingmodel "github.com/apache/airavata/api/sharing/model"
)

// Principals loads the principal a stored user acts as.
type Principals interface {
	Principal(ctx context.Context, id string) (*auth.Principal, error)
}

// requireContentWritable allows writing a product's bytes only when the caller or the
// product's owner holds WRITE on its storage, so READ on a storage never becomes a write
// through a product registered on it.
func requireContentWritable(ctx context.Context, a storageAccess, principals Principals, product *model.DataProduct) error {
	if product.InPlaceConfigID() != nil || product.DataStorageID == nil {
		return nil
	}
	st, err := a.storages.FindByID(ctx, *product.DataStorageID)
	if err != nil {
		return notFoundAs(err, "Data storage not found: %s", *product.DataStorageID)
	}
	held, _, err := a.permissionOf(ctx, st)
	if err != nil {
		return err
	}
	if held.Allows(sharingmodel.AccessPermissionWrite) {
		return nil
	}
	caller := auth.FromContext(ctx)
	if product.OwnerID != nil && principals != nil && (caller == nil || caller.Name != *product.OwnerID) {
		owner, err := principals.Principal(ctx, *product.OwnerID)
		if err != nil {
			return err
		}
		held, _, err = a.permissionOf(auth.WithPrincipal(ctx, owner), st)
		if err != nil {
			return err
		}
		if held.Allows(sharingmodel.AccessPermissionWrite) {
			return nil
		}
	}
	return httpx.Forbidden("Access denied: data product %s is on data storage %s, which neither you nor its owner may write to",
		product.ID, st.ID)
}
