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
	"errors"
	"fmt"
	"net/http"

	"github.com/apache/airavata/internal/httpx"
	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/transfer"

	credsvc "github.com/apache/airavata/api/credentials/service"
	model "github.com/apache/airavata/api/data/model"
	"github.com/apache/airavata/api/data/repository"
)

// InPlaceLocator opens the file system a cluster config logs in to. A product tracked in
// place (storage type HPC) names a cluster config rather than a storage.
type InPlaceLocator interface {
	ForConfig(ctx context.Context, configID, actor string) (storage.Store, storage.Driver, storage.Config, error)
}

// StorageOpener turns a registered storage into an opened storage.Store through the
// driver registry. It performs no authorisation: callers authorise the record first.
type StorageOpener struct {
	registry *storage.Registry
	storages *repository.DataStorageRepository
	creds    *credsvc.Access
	inPlace  InPlaceLocator
}

// NewStorageOpener returns an opener over registry.
func NewStorageOpener(registry *storage.Registry, storages *repository.DataStorageRepository, creds *credsvc.Access, inPlace InPlaceLocator) *StorageOpener {
	return &StorageOpener{registry: registry, storages: storages, creds: creds, inPlace: inPlace}
}

// Opened is an opened storage with what a caller records about it.
type Opened struct {
	Store  storage.Store
	Kind   storage.Kind
	driver storage.Driver
	config storage.Config
}

// URI renders a display URI for p on this storage.
func (o *Opened) URI(p string) string { return o.driver.URI(o.config, p) }

// CleanPath validates p for this storage's kind.
func (o *Opened) CleanPath(p string) (string, error) {
	return storage.CleanPath(p, o.driver.PathRules())
}

func (o *StorageOpener) OpenStorage(ctx context.Context, storageID, actor string) (*Opened, error) {
	s, err := o.storages.FindByID(ctx, storageID)
	if err != nil {
		return nil, notFoundAs(err, "Data storage not found: %s", storageID)
	}
	return o.open(ctx, s, actor)
}

func (o *StorageOpener) open(ctx context.Context, s *model.DataStorage, actor string) (*Opened, error) {
	kind := storage.Kind(s.EffectiveKind())
	driver, err := o.registry.Driver(kind)
	if err != nil {
		return nil, httpx.Conflict("Storage %s is of kind %s, which this server does not support", s.ID, kind)
	}
	cfg, err := driver.ParseConfig(s.EffectiveConfig())
	if err != nil {
		return nil, httpx.Conflict("Storage %s is missing the settings a transfer needs: %v", s.ID, err)
	}
	var secret any
	switch {
	case s.SSHCredential != nil:
		secret = *s.SSHCredential
	case s.CredentialID != nil:
		if secret, err = o.creds.Open(ctx, *s.CredentialID); err != nil {
			return nil, err
		}
	case !s.Anonymous:
		return nil, httpx.Conflict("Storage %s names no credential to transfer with", s.ID)
	}
	st, err := driver.Open(ctx, storage.Target{StorageID: s.ID, Config: cfg, Secret: secret, Actor: actor})
	if err != nil {
		return nil, StorageError(err, "Could not open storage %s", s.ID)
	}
	return &Opened{Store: st, Kind: kind, driver: driver, config: cfg}, nil
}

func (o *StorageOpener) OpenLocation(ctx context.Context, storageType model.DataStorageType, id, actor string) (*Opened, error) {
	if storageType == model.DataStorageTypeHPC {
		st, driver, cfg, err := o.inPlace.ForConfig(ctx, id, actor)
		if err != nil {
			return nil, StorageError(err, "Could not reach cluster config %s", id)
		}
		return &Opened{Store: st, Kind: storage.KindSCP, driver: driver, config: cfg}, nil
	}
	return o.OpenStorage(ctx, id, actor)
}

// OpenProduct opens the store a file product's bytes live on and returns its path there.
func (o *StorageOpener) OpenProduct(ctx context.Context, product *model.DataProduct, actor string) (storage.Store, string, error) {
	if product.Path == nil || *product.Path == "" {
		return nil, "", httpx.Conflict("Data product %s names no path to transfer", product.ID)
	}
	location := product.DataStorageID
	if id := product.InPlaceConfigID(); id != nil {
		location = id
	}
	if location == nil {
		return nil, "", httpx.Conflict("Data product %s names no storage to transfer through", product.ID)
	}
	opened, err := o.OpenLocation(ctx, product.DataStorageType, *location, actor)
	if err != nil {
		return nil, "", err
	}
	return opened.Store, *product.Path, nil
}

// StorageError maps a classified storage error to an HTTP error. The provider's own
// message stays wrapped: it can name URLs, accounts and signatures.
func StorageError(err error, format string, args ...any) error {
	var httpErr *httpx.Error
	if errors.As(err, &httpErr) {
		return err
	}
	msg := fmt.Sprintf(format, args...)
	if tooLarge, ok := transfer.IsTooLarge(err); ok {
		return &httpx.Error{Status: http.StatusRequestEntityTooLarge, Message: msg + ": " + tooLarge.Error(), Err: err}
	}
	switch storage.Classify(err) {
	case storage.ErrNotFound:
		return &httpx.Error{Status: http.StatusNotFound, Message: msg + ": nothing is stored at its path", Err: err}
	case storage.ErrPermission:
		return &httpx.Error{Status: http.StatusForbidden, Message: msg + ": the storage refused access", Err: err}
	case storage.ErrInvalid:
		return &httpx.Error{Status: http.StatusBadRequest, Message: msg + ": " + err.Error(), Err: err}
	}
	return &httpx.Error{Status: http.StatusBadGateway, Message: msg, Err: err}
}
