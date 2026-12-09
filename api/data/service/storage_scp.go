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
	"encoding/json"

	"github.com/apache/airavata/internal/storage"

	dto "github.com/apache/airavata/api/data/dto"
	sharingmodel "github.com/apache/airavata/api/sharing/model"
)

// The deprecated /scp-data-storages façade: kind SCP only, with its original bodies.

const scpKind = string(storage.KindSCP)

func scpSpec(req *dto.SCPDataStorageRequest) storageSpec {
	config, _ := json.Marshal(req.SSHConfig())
	return storageSpec{name: req.DataName, kind: scpKind, config: config, sshCredentialID: &req.SSHCredentialID}
}

// ListSCP lists every SCP storage; needs storage:list.
func (s *DataStorageService) ListSCP(ctx context.Context) ([]dto.SCPDataStorageResponse, error) {
	storages, err := s.listAll(ctx, scpKind)
	if err != nil {
		return nil, err
	}
	return dto.ToSCPDataStorageResponses(storages), nil
}

// ListMineSCP lists the caller's SCP storages.
func (s *DataStorageService) ListMineSCP(ctx context.Context) ([]dto.SCPDataStorageResponse, error) {
	storages, err := s.listMine(ctx, scpKind)
	if err != nil {
		return nil, err
	}
	return dto.ToSCPDataStorageResponses(storages), nil
}

// ListSharedWithMeSCP lists the SCP storages shared with the caller.
func (s *DataStorageService) ListSharedWithMeSCP(ctx context.Context) ([]dto.SCPDataStorageResponse, error) {
	held, err := s.listShared(ctx, scpKind)
	if err != nil {
		return nil, err
	}
	out := make([]dto.SCPDataStorageResponse, 0, len(held))
	for _, h := range held {
		out = append(out, dto.ToSCPDataStorageResponseWith(h.storage, string(h.held)))
	}
	return out, nil
}

// GetSCP returns one SCP storage the caller may read.
func (s *DataStorageService) GetSCP(ctx context.Context, id string) (*dto.SCPDataStorageResponse, error) {
	h, err := s.get(ctx, id, scpKind)
	if err != nil {
		return nil, err
	}
	out := dto.ToSCPDataStorageResponseWith(h.storage, string(h.held))
	return &out, nil
}

// CreateSCP registers an SCP storage owned by the caller.
func (s *DataStorageService) CreateSCP(ctx context.Context, req *dto.SCPDataStorageRequest) (*dto.SCPDataStorageResponse, error) {
	st, err := s.create(ctx, scpSpec(req))
	if err != nil {
		return nil, err
	}
	out := dto.ToSCPDataStorageResponseWith(st, string(sharingmodel.AccessPermissionWrite))
	return &out, nil
}

// UpdateSCP replaces an SCP storage.
func (s *DataStorageService) UpdateSCP(ctx context.Context, id string, req *dto.SCPDataStorageRequest) (*dto.SCPDataStorageResponse, error) {
	spec := scpSpec(req)
	spec.keepRootPath = true
	h, err := s.update(ctx, id, scpKind, spec)
	if err != nil {
		return nil, err
	}
	out := dto.ToSCPDataStorageResponseWith(h.storage, string(h.held))
	return &out, nil
}

// DeleteSCP removes an SCP storage.
func (s *DataStorageService) DeleteSCP(ctx context.Context, id string) error {
	return s.delete(ctx, id, scpKind)
}
