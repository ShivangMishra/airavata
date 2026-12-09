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

// Package data holds the data-registration entities.
package model

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	cred "github.com/apache/airavata/api/credentials/model"
	iammodel "github.com/apache/airavata/api/iam/model"
)

// DataStorageType is a product's storage kind, or HPC for an output tracked in place.
type DataStorageType string

const (
	DataStorageTypeSCP DataStorageType = "SCP"
	DataStorageTypeS3  DataStorageType = "S3"
	DataStorageTypeHPC DataStorageType = "HPC"
)

func (t DataStorageType) Valid() bool {
	switch t {
	case DataStorageTypeSCP, DataStorageTypeS3, DataStorageTypeHPC:
		return true
	}
	return false
}

// Legacy-column sentinels for non-SSH storages, so a rolled-back binary fails to resolve, not panics.
const (
	SentinelPort      = 22
	SentinelLoginUser = "airavata-unsupported"
)

// SentinelHost is the legacy host_name of a storage of kind (RFC 2606 .invalid).
func SentinelHost(kind string) string { return strings.ToLower(kind) + ".invalid" }

// DataStorage is where data products live; Kind picks the driver, Config is its non-secret settings.
type DataStorage struct {
	ID   string  `gorm:"column:data_id;primaryKey;type:varchar(36)" json:"dataId"`
	Name *string `gorm:"column:data_name;type:varchar(255)" json:"dataName,omitempty"`

	Kind   string          `gorm:"column:kind;type:varchar(32);not null;default:SCP" json:"kind"`
	Config json.RawMessage `gorm:"column:config;type:text;serializer:json" json:"config,omitempty"`

	HostName *string `gorm:"column:host_name;type:varchar(255)" json:"hostName,omitempty"`
	Port     *int    `gorm:"column:port;type:int" json:"port,omitempty"`

	LoginUser *string `gorm:"column:login_user;type:varchar(255)" json:"loginUser,omitempty"`

	SSHCredentialID *string             `gorm:"column:ssh_credential_id;type:varchar(36);index" json:"sshCredentialId,omitempty"`
	SSHCredential   *cred.SSHCredential `gorm:"references:ID;constraint:OnDelete:RESTRICT,OnUpdate:CASCADE" json:"sshCredential,omitempty"`

	CredentialID *string          `gorm:"column:credential_id;type:varchar(36);index" json:"credentialId,omitempty"`
	Credential   *cred.Credential `gorm:"references:ID;constraint:OnDelete:RESTRICT,OnUpdate:CASCADE" json:"-"`

	Anonymous bool `gorm:"column:anonymous;not null;default:false;check:chk_scp_data_storages_one_credential,(CASE WHEN ssh_credential_id IS NULL THEN 0 ELSE 1 END) + (CASE WHEN credential_id IS NULL THEN 0 ELSE 1 END) + (CASE WHEN anonymous THEN 1 ELSE 0 END) <= 1" json:"anonymous"`

	// OwnerID is named for its role because ownership, not mere reference, is what the
	// authorisation checks read. RESTRICT: a user who still owns storages cannot be
	// deleted out from under them.
	OwnerID *string        `gorm:"column:user_id;type:varchar(255);index" json:"ownerId,omitempty"`
	Owner   *iammodel.User `gorm:"references:ID;constraint:OnDelete:RESTRICT,OnUpdate:CASCADE" json:"-"`

	CreatedAt int64 `gorm:"column:created_at;not null;default:0;autoCreateTime:milli" json:"createdAt"`
	UpdatedAt int64 `gorm:"column:updated_at;not null;default:0;autoUpdateTime:milli" json:"updatedAt"`
}

// TableName returns the table backing DataStorage; renamed only in the contract release.
func (DataStorage) TableName() string { return "scp_data_storages" }

// OwnedBy reports whether userID owns this storage. A storage with no owner is owned
// by nobody, so it must not match the empty principal name.
func (s *DataStorage) OwnedBy(userID string) bool {
	return s.OwnerID != nil && *s.OwnerID == userID
}

// BeforeCreate assigns a UUID and the timestamps, which GORM skips for columns tagged with a default.
func (s *DataStorage) BeforeCreate(*gorm.DB) error {
	if s.ID == "" {
		s.ID = uuid.NewString()
	}
	if s.CreatedAt == 0 {
		s.CreatedAt = time.Now().UnixMilli()
	}
	if s.UpdatedAt == 0 {
		s.UpdatedAt = s.CreatedAt
	}
	return nil
}

// SSHConfig is the config of an SSH-family storage, mirrored in the legacy columns.
type SSHConfig struct {
	Host      string `json:"host"`
	Port      int    `json:"port,omitempty"`
	LoginUser string `json:"loginUser"`
	RootPath  string `json:"rootPath,omitempty"`
}

// HasConfig reports whether config was written; the previous release omits it.
func (s *DataStorage) HasConfig() bool {
	c := strings.TrimSpace(string(s.Config))
	return c != "" && c != "null"
}

// EffectiveConfig returns config, rebuilt from the legacy columns for older SSH rows.
func (s *DataStorage) EffectiveConfig() json.RawMessage {
	if s.HasConfig() {
		return s.Config
	}
	var c SSHConfig
	if s.HostName != nil {
		c.Host = *s.HostName
	}
	if s.Port != nil {
		c.Port = *s.Port
	}
	if s.LoginUser != nil {
		c.LoginUser = *s.LoginUser
	}
	raw, _ := json.Marshal(c)
	return raw
}

// EffectiveKind returns Kind, defaulting to SCP for a row that predates it.
func (s *DataStorage) EffectiveKind() string {
	if s.Kind == "" {
		return string(DataStorageTypeSCP)
	}
	return s.Kind
}
