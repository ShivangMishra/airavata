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

// Package workarea gives server-side access to a run's work directory, looked up by
// the process's type, so staging never assumes which compute backend a run is on.
package workarea

import (
	"context"
	"encoding/json"
	"fmt"

	computerepo "github.com/apache/airavata/api/compute/repository"
	procmodel "github.com/apache/airavata/api/process/model"
	"github.com/apache/airavata/internal/storage"
)

// WorkArea returns a store over a run's work directory, or storage.ErrUnsupported when
// the server cannot reach it.
type WorkArea interface {
	Store(ctx context.Context, proc *procmodel.Process) (storage.Store, error)
}

// Areas maps a process type to its work area. It is built once, in internal/app.
type Areas map[procmodel.ProcessType]WorkArea

// For returns the work area of proc's type.
func (a Areas) For(proc *procmodel.Process) (WorkArea, error) {
	if proc.ProcessType == nil {
		return nil, fmt.Errorf("process %s has no process type", proc.ID)
	}
	w, ok := a[*proc.ProcessType]
	if !ok {
		return nil, fmt.Errorf("process type %s has no work area: %w", *proc.ProcessType, storage.ErrUnsupported)
	}
	return w, nil
}

// Slurm reaches a batch run's work directory over SSH, as the cluster config it was
// submitted under.
type Slurm struct {
	configs  *computerepo.SlurmClusterConfigRepository
	registry *storage.Registry
}

// NewSlurm returns the Slurm work area.
func NewSlurm(configs *computerepo.SlurmClusterConfigRepository, registry *storage.Registry) *Slurm {
	return &Slurm{configs: configs, registry: registry}
}

// Store opens the work area of a batch run, acting for the run's owner.
func (s *Slurm) Store(ctx context.Context, proc *procmodel.Process) (storage.Store, error) {
	if proc.BatchProcess == nil {
		return nil, fmt.Errorf("process %s carries no batch process section", proc.ID)
	}
	actor := ""
	if proc.OwnerID != nil {
		actor = *proc.OwnerID
	}
	st, _, _, err := s.ForConfig(ctx, proc.BatchProcess.SlurmClusterConfigID, actor)
	return st, err
}

// ForConfig opens the cluster as one cluster config logs in to it. It is how a product
// tracked in place is reached, since such a product names its config, not a run.
func (s *Slurm) ForConfig(ctx context.Context, configID, actor string) (storage.Store, storage.Driver, storage.Config, error) {
	config, err := s.configs.FindByID(ctx, configID)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("slurm cluster config %s: %w", configID, err)
	}
	if config.SlurmCluster == nil || config.SSHCredential == nil {
		return nil, nil, nil, fmt.Errorf("slurm cluster config %s is missing the cluster or key a transfer needs", config.ID)
	}
	driver, err := s.registry.Driver(storage.KindSCP)
	if err != nil {
		return nil, nil, nil, err
	}
	raw, _ := json.Marshal(map[string]any{
		"host":      config.SlurmCluster.HeadnodeHost,
		"port":      config.SlurmCluster.HeadnodePort,
		"loginUser": config.LoginUser,
	})
	cfg, err := driver.ParseConfig(raw)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("slurm cluster config %s: %w", config.ID, err)
	}
	st, err := driver.Open(ctx, storage.Target{StorageID: config.ID, Config: cfg, Secret: *config.SSHCredential, Actor: actor})
	if err != nil {
		return nil, nil, nil, err
	}
	return st, driver, cfg, nil
}
