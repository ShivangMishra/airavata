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
	"bytes"
	"context"
	"encoding/json"

	"gorm.io/gorm"

	"github.com/apache/airavata/internal/auth"
	"github.com/apache/airavata/internal/httpx"
	"github.com/apache/airavata/internal/permission"
	"github.com/apache/airavata/internal/ptr"
	"github.com/apache/airavata/internal/storage"

	credmodel "github.com/apache/airavata/api/credentials/model"
	credsvc "github.com/apache/airavata/api/credentials/service"
	dto "github.com/apache/airavata/api/data/dto"
	model "github.com/apache/airavata/api/data/model"
	"github.com/apache/airavata/api/data/repository"
	iamrepo "github.com/apache/airavata/api/iam/repository"
	sharingmodel "github.com/apache/airavata/api/sharing/model"
	sharingrepo "github.com/apache/airavata/api/sharing/repository"
	sharingsvc "github.com/apache/airavata/api/sharing/service"
)

type storageAccess struct {
	access
	storages *repository.DataStorageRepository
	sharing  *sharingrepo.Repository
}

func (a storageAccess) withTx(tx *gorm.DB) storageAccess {
	return storageAccess{
		access:   a.access.WithTx(tx),
		storages: a.storages.WithTx(tx),
		sharing:  a.sharing.WithTx(tx),
	}
}

func (a storageAccess) requireStorage(ctx context.Context, id string) (*model.DataStorage, error) {
	return a.requireStorageOfKind(ctx, id, "")
}

// requireStorageOfKind loads a storage; a kind other than kind (when set) is not found,
// so the SCP façade never reveals an object store.
func (a storageAccess) requireStorageOfKind(ctx context.Context, id, kind string) (*model.DataStorage, error) {
	label := "Data storage"
	if kind == string(storage.KindSCP) {
		label = "SCP data storage"
	}
	s, err := a.storages.FindByID(ctx, id)
	if err != nil {
		return nil, notFoundAs(err, "%s not found: %s", label, id)
	}
	if kind != "" && s.EffectiveKind() != kind {
		return nil, httpx.NotFound("%s not found: %s", label, id)
	}
	return s, nil
}

func (a storageAccess) permissionOf(ctx context.Context, s *model.DataStorage) (sharingmodel.AccessPermission, bool, error) {
	shares, err := a.sharing.FindByResource(ctx, sharingmodel.ResourceTypeDataStorage, s.ID)
	if err != nil {
		return sharingmodel.AccessPermissionNone, false, err
	}
	return a.access.PermissionOf(ctx, s.OwnerID, shares)
}

func (a storageAccess) require(ctx context.Context, s *model.DataStorage, want sharingmodel.AccessPermission) (sharingmodel.AccessPermission, error) {
	held, _, err := a.permissionOf(ctx, s)
	if err != nil {
		return sharingmodel.AccessPermissionNone, err
	}
	if !held.Allows(want) {
		return sharingmodel.AccessPermissionNone, httpx.Forbidden(
			"Access denied: data storage %s is not shared with you for %s", s.ID, want)
	}
	return held, nil
}

func (a storageAccess) requireControl(ctx context.Context, s *model.DataStorage) error {
	_, controls, err := a.permissionOf(ctx, s)
	if err != nil {
		return err
	}
	if !controls {
		return httpx.Forbidden("Access denied: only the owner of data storage %s may do that", s.ID)
	}
	return nil
}

func requireStorageReadable(ctx context.Context, base access, sharing *sharingrepo.Repository, s *model.DataStorage) error {
	a := storageAccess{access: base, sharing: sharing}
	_, err := a.require(ctx, s, sharingmodel.AccessPermissionRead)
	return err
}

// DataStorageService manages storages of every kind; each kind's driver supplies its rules.
type DataStorageService struct {
	storageAccess
	db       *gorm.DB
	registry *storage.Registry
	keys     *credsvc.KeyAccess
	creds    *credsvc.Access
	opener   *StorageOpener
	products *repository.DataProductRepository
	users    *iamrepo.UserRepository
	inUse    []StagingReferrer
}

// NewDataStorageService returns a storage service.
func NewDataStorageService(
	db *gorm.DB,
	storages *repository.DataStorageRepository,
	sharing *sharingrepo.Repository,
	registry *storage.Registry,
	keys *credsvc.KeyAccess,
	creds *credsvc.Access,
	opener *StorageOpener,
	products *repository.DataProductRepository,
	users *iamrepo.UserRepository,
	members *iamrepo.GroupMemberRepository,
	inUse ...StagingReferrer,
) *DataStorageService {
	return &DataStorageService{
		storageAccess: storageAccess{
			access:   sharingsvc.NewAccess(members),
			storages: storages,
			sharing:  sharing,
		},
		db:       db,
		registry: registry,
		keys:     keys,
		creds:    creds,
		opener:   opener,
		products: products,
		users:    users,
		inUse:    inUse,
	}
}

// storageSpec is a create/update request in one shape for both route families.
type storageSpec struct {
	name            *string
	kind            string
	config          json.RawMessage
	sshCredentialID *string
	credentialID    *string
	anonymous       bool
	// keepRootPath carries the stored rootPath over: the SCP façade's body has no field for it.
	keepRootPath bool
}

func specOf(req *dto.DataStorageRequest) storageSpec {
	return storageSpec{name: req.DataName, kind: req.Kind, config: req.Config,
		sshCredentialID: req.SSHCredentialID, credentialID: req.CredentialID, anonymous: req.Anonymous}
}

type heldStorage struct {
	storage *model.DataStorage
	held    sharingmodel.AccessPermission
}

func (s *DataStorageService) listAll(ctx context.Context, kind string) ([]model.DataStorage, error) {
	if _, err := auth.RequirePermission(ctx, permission.StorageList); err != nil {
		return nil, err
	}
	return s.storages.FindAll(ctx, kind)
}

func (s *DataStorageService) listMine(ctx context.Context, kind string) ([]model.DataStorage, error) {
	principal, err := auth.RequireAuthenticated(ctx)
	if err != nil {
		return nil, err
	}
	return s.storages.FindByOwnerID(ctx, principal.Name, kind)
}

func (s *DataStorageService) listShared(ctx context.Context, kind string) ([]heldStorage, error) {
	principal, err := auth.RequireAuthenticated(ctx)
	if err != nil {
		return nil, err
	}
	ids, err := s.sharing.ResourceIDsSharedWith(ctx, sharingmodel.ResourceTypeDataStorage, principal.Name)
	if err != nil {
		return nil, err
	}
	storages, err := s.storages.FindByIDsExcludingOwner(ctx, ids, principal.Name, kind)
	if err != nil {
		return nil, err
	}
	out := make([]heldStorage, 0, len(storages))
	for i := range storages {
		held, _, err := s.permissionOf(ctx, &storages[i])
		if err != nil {
			return nil, err
		}
		if held == sharingmodel.AccessPermissionNone {
			continue
		}
		out = append(out, heldStorage{&storages[i], held})
	}
	return out, nil
}

func (s *DataStorageService) get(ctx context.Context, id, kind string) (heldStorage, error) {
	st, err := s.requireStorageOfKind(ctx, id, kind)
	if err != nil {
		return heldStorage{}, err
	}
	held, err := s.require(ctx, st, sharingmodel.AccessPermissionRead)
	if err != nil {
		return heldStorage{}, err
	}
	return heldStorage{st, held}, nil
}

// apply validates spec, resolves its credential and writes both onto dst with the legacy columns.
func (s *DataStorageService) apply(ctx context.Context, tx *gorm.DB, dst *model.DataStorage, spec storageSpec, current *model.DataStorage) error {
	driver, err := s.registry.Driver(storage.Kind(spec.kind))
	if err != nil {
		return httpx.BadRequest("Storage kind %s is not supported by this server", spec.kind)
	}
	config, err := normalizeConfig(driver, spec.config)
	if err != nil {
		return httpx.BadRequest("Invalid %s config: %v", spec.kind, err)
	}
	sshFamily := len(driver.CredentialKinds()) == 0

	dst.Name = spec.name
	dst.Kind = spec.kind
	dst.Config = config
	dst.SSHCredentialID, dst.SSHCredential = nil, nil
	dst.CredentialID, dst.Credential = nil, nil
	dst.Anonymous = false

	switch {
	case sshFamily:
		if spec.sshCredentialID == nil || spec.credentialID != nil || spec.anonymous {
			return httpx.BadRequest("A %s storage authenticates with an SSH credential: give sshCredentialId", spec.kind)
		}
		keys := s.keys.WithTx(tx)
		var key *credmodel.SSHCredential
		if current != nil && current.SSHCredentialID != nil && *current.SSHCredentialID == *spec.sshCredentialID {
			key, err = keys.Find(ctx, *spec.sshCredentialID)
		} else {
			key, err = keys.RequireOwned(ctx, *spec.sshCredentialID)
		}
		if err != nil {
			return err
		}
		dst.SSHCredentialID, dst.SSHCredential = &key.ID, key
		var c model.SSHConfig
		if err := json.Unmarshal(config, &c); err != nil {
			return err
		}
		dst.HostName, dst.Port, dst.LoginUser = ptr.To(c.Host), ptr.To(c.Port), ptr.To(c.LoginUser)
	default:
		if spec.sshCredentialID != nil || (spec.credentialID == nil) == !spec.anonymous {
			return httpx.BadRequest("A %s storage takes exactly one of credentialId (%v) and anonymous", spec.kind, driver.CredentialKinds())
		}
		if spec.credentialID != nil {
			creds := s.creds.WithTx(tx)
			var c *credmodel.Credential
			if current != nil && current.CredentialID != nil && *current.CredentialID == *spec.credentialID {
				c, err = creds.Find(ctx, *spec.credentialID)
			} else {
				c, err = creds.RequireOwned(ctx, *spec.credentialID, driver.CredentialKinds()...)
			}
			if err != nil {
				return err
			}
			dst.CredentialID, dst.Credential = &c.ID, c
		}
		dst.Anonymous = spec.anonymous
		dst.HostName = ptr.To(model.SentinelHost(spec.kind))
		dst.Port = ptr.To(model.SentinelPort)
		dst.LoginUser = ptr.To(model.SentinelLoginUser)
	}
	return nil
}

func normalizeConfig(driver storage.Driver, raw json.RawMessage) (json.RawMessage, error) {
	cfg, err := driver.ParseConfig(raw)
	if err != nil {
		return nil, err
	}
	return json.Marshal(cfg)
}

func credentialChanged(current *model.DataStorage, spec storageSpec) bool {
	return ptr.FromOr(current.SSHCredentialID, "") != ptr.FromOr(spec.sshCredentialID, "") ||
		ptr.FromOr(current.CredentialID, "") != ptr.FromOr(spec.credentialID, "") ||
		current.Anonymous != spec.anonymous
}

// identityChanged reports whether an update repoints a storage: its config or credential.
func identityChanged(driver storage.Driver, current, next *model.DataStorage) bool {
	before, err := normalizeConfig(driver, current.EffectiveConfig())
	if err != nil || !bytes.Equal(before, next.Config) {
		return true
	}
	return ptr.FromOr(current.SSHCredentialID, "") != ptr.FromOr(next.SSHCredentialID, "") ||
		ptr.FromOr(current.CredentialID, "") != ptr.FromOr(next.CredentialID, "") ||
		current.Anonymous != next.Anonymous
}

func (s *DataStorageService) create(ctx context.Context, spec storageSpec) (*model.DataStorage, error) {
	principal, err := auth.RequireAuthenticated(ctx)
	if err != nil {
		return nil, err
	}
	var out *model.DataStorage
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		owner, err := s.users.WithTx(tx).FindByID(ctx, principal.Name)
		if err != nil {
			return notFoundAs(err, "No user record found for authenticated principal: %s", principal.Name)
		}
		st := &model.DataStorage{OwnerID: &owner.ID}
		if err := s.apply(ctx, tx, st, spec, nil); err != nil {
			return err
		}
		if err := s.storages.WithTx(tx).Save(ctx, st); err != nil {
			return err
		}
		out = st
		return nil
	})
	return out, err
}

// update replaces a storage; repointing a non-SSH kind is owner-only, admins included.
func (s *DataStorageService) update(ctx context.Context, id, kind string, spec storageSpec) (heldStorage, error) {
	var out heldStorage
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		access := s.storageAccess.withTx(tx)
		current, err := access.requireStorageOfKind(ctx, id, kind)
		if err != nil {
			return err
		}
		held, _, err := access.permissionOf(ctx, current)
		if err != nil {
			return err
		}
		if !held.Allows(sharingmodel.AccessPermissionWrite) {
			return httpx.Forbidden("Access denied: data storage %s is not shared with you for %s", id, sharingmodel.AccessPermissionWrite)
		}
		if spec.kind != current.EffectiveKind() {
			return httpx.BadRequest("The kind of data storage %s cannot be changed", id)
		}
		if spec.keepRootPath {
			spec.config = withStoredRootPath(spec.config, current)
		}
		principal, err := auth.RequireAuthenticated(ctx)
		if err != nil {
			return err
		}
		driver, err := s.registry.Driver(storage.Kind(spec.kind))
		ownerOnly := err == nil && len(driver.CredentialKinds()) > 0 && !current.OwnedBy(principal.Name)
		denied := httpx.Forbidden("Access denied: only the owner of data storage %s may change its config or credential", id)
		if ownerOnly && credentialChanged(current, spec) {
			return denied
		}
		next := *current
		if err := s.apply(ctx, tx, &next, spec, current); err != nil {
			return err
		}
		if ownerOnly && identityChanged(driver, current, &next) {
			return denied
		}
		if err := access.storages.Save(ctx, &next); err != nil {
			return err
		}
		if before, err := normalizeConfig(driver, current.EffectiveConfig()); err != nil || !bytes.Equal(before, next.Config) {
			if err := s.products.WithTx(tx).ForgetVerifiedOnStorage(ctx, id); err != nil {
				return err
			}
		}
		out = heldStorage{&next, held}
		return nil
	})
	return out, err
}

// withStoredRootPath returns config with the stored storage's rootPath, if it has one.
func withStoredRootPath(config json.RawMessage, current *model.DataStorage) json.RawMessage {
	var stored, next model.SSHConfig
	if json.Unmarshal(current.EffectiveConfig(), &stored) != nil || stored.RootPath == "" {
		return config
	}
	if json.Unmarshal(config, &next) != nil {
		return config
	}
	next.RootPath = stored.RootPath
	out, err := json.Marshal(next)
	if err != nil {
		return config
	}
	return out
}

func (s *DataStorageService) delete(ctx context.Context, id, kind string) error {
	st, err := s.requireStorageOfKind(ctx, id, kind)
	if err != nil {
		return err
	}
	if err := s.requireControl(ctx, st); err != nil {
		return err
	}
	products, err := s.products.FindByDataStorageID(ctx, st.ID)
	if err != nil {
		return err
	}
	if len(products) > 0 {
		return httpx.Conflict("Data storage %s still holds %d data product(s)", st.ID, len(products))
	}
	for _, r := range s.inUse {
		n, err := r.CountActiveByDataStorage(ctx, st.ID)
		if err != nil {
			return err
		}
		if n > 0 {
			return httpx.Conflict("Data storage %s is used by %d staging task(s) of a run that has not finished", st.ID, n)
		}
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := s.sharing.WithTx(tx).DeleteByResources(ctx, sharingmodel.ResourceTypeDataStorage, []string{st.ID}); err != nil {
			return err
		}
		return s.storages.WithTx(tx).Delete(ctx, st)
	})
}

// List returns every storage; needs storage:list.
func (s *DataStorageService) List(ctx context.Context) ([]dto.DataStorageResponse, error) {
	storages, err := s.listAll(ctx, "")
	if err != nil {
		return nil, err
	}
	return dto.ToDataStorageResponses(storages), nil
}

// ListMine returns the caller's own storages.
func (s *DataStorageService) ListMine(ctx context.Context) ([]dto.DataStorageResponse, error) {
	storages, err := s.listMine(ctx, "")
	if err != nil {
		return nil, err
	}
	return dto.ToDataStorageResponses(storages), nil
}

// ListSharedWithMe returns the storages shared with the caller.
func (s *DataStorageService) ListSharedWithMe(ctx context.Context) ([]dto.DataStorageResponse, error) {
	held, err := s.listShared(ctx, "")
	if err != nil {
		return nil, err
	}
	out := make([]dto.DataStorageResponse, 0, len(held))
	for _, h := range held {
		out = append(out, dto.ToDataStorageResponseWith(h.storage, string(h.held)))
	}
	return out, nil
}

// Get returns one storage the caller may read.
func (s *DataStorageService) Get(ctx context.Context, id string) (*dto.DataStorageResponse, error) {
	h, err := s.get(ctx, id, "")
	if err != nil {
		return nil, err
	}
	out := dto.ToDataStorageResponseWith(h.storage, string(h.held))
	return &out, nil
}

// Create registers a storage owned by the caller.
func (s *DataStorageService) Create(ctx context.Context, req *dto.DataStorageRequest) (*dto.DataStorageResponse, error) {
	st, err := s.create(ctx, specOf(req))
	if err != nil {
		return nil, err
	}
	out := dto.ToDataStorageResponseWith(st, string(sharingmodel.AccessPermissionWrite))
	return &out, nil
}

// Update replaces a storage's name, config and credential; the kind is fixed.
func (s *DataStorageService) Update(ctx context.Context, id string, req *dto.DataStorageRequest) (*dto.DataStorageResponse, error) {
	h, err := s.update(ctx, id, "", specOf(req))
	if err != nil {
		return nil, err
	}
	out := dto.ToDataStorageResponseWith(h.storage, string(h.held))
	return &out, nil
}

// Delete removes a storage that holds no products and no active staging task.
func (s *DataStorageService) Delete(ctx context.Context, id string) error {
	return s.delete(ctx, id, "")
}
