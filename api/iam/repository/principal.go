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

package repository

import (
	"context"
	"errors"

	"gorm.io/gorm"

	"github.com/apache/airavata/internal/auth"
	"github.com/apache/airavata/internal/role"

	model "github.com/apache/airavata/api/iam/model"
)

// PrincipalLoader builds the principal a stored user acts as, for checks made on that user's behalf.
type PrincipalLoader struct {
	db          *gorm.DB
	roles       DBRoleLookup
	permissions *PermissionResolver
}

// NewPrincipalLoader returns a loader over db, resolving permissions as the middleware does.
func NewPrincipalLoader(db *gorm.DB, permissions *PermissionResolver) *PrincipalLoader {
	return &PrincipalLoader{db: db, roles: DBRoleLookup{DB: db}, permissions: permissions}
}

// Principal returns id's principal. An unknown or inactive user holds no permission.
func (l *PrincipalLoader) Principal(ctx context.Context, id string) (*auth.Principal, error) {
	var p *auth.Principal
	switch {
	case id == auth.RootUsername:
		p = &auth.Principal{Name: id, Authorities: []string{string(role.SuperAdmin)}}
	case auth.IsServiceAccountID(id):
		p = auth.ServiceAccountPrincipal(id)
	default:
		var user model.User
		err := l.db.WithContext(ctx).Where("user_id = ?", id).Take(&user).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return &auth.Principal{Name: id}, nil
		}
		if err != nil {
			return nil, err
		}
		p = &auth.Principal{Name: id, Authorities: l.roles.Roles(ctx, id)}
		if user.Status != nil {
			p.Status = string(*user.Status)
		}
	}
	if p.Active() {
		p.Permissions = l.permissions.Permissions(ctx, id, p.Authorities)
	}
	return p, nil
}
