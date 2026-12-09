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

package dto

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/apache/airavata/internal/httpx"
	"github.com/apache/airavata/internal/ptr"

	creddto "github.com/apache/airavata/api/credentials/dto"
	model "github.com/apache/airavata/api/data/model"
)

// defaultSSHPort is used when a request omits the port, so the common case of a
// standard SSH host does not have to state it.
const defaultSSHPort = 22

// SCPDataStorageRequest is the create/update payload for a storage.
//
// There is no owner field: ownership comes from the access token and is immutable, so
// a storage can neither be registered on someone else's behalf nor handed over by
// editing it.
type SCPDataStorageRequest struct {
	DataName *string `json:"dataName"`

	HostName string `json:"hostName"`
	Port     *int   `json:"port"`

	LoginUser string `json:"loginUser"`

	SSHCredentialID string `json:"sshCredentialId"`
}

// Validate implements httpx.Validator.
func (r *SCPDataStorageRequest) Validate() []httpx.FieldError {
	var c httpx.Constraints
	c.NotBlankPtr("dataName", "Data name cannot be blank", r.DataName)
	c.NotBlank("hostName", "Host name cannot be blank", r.HostName)
	c.NotBlank("loginUser", "Login user cannot be blank", r.LoginUser)
	c.NotBlank("sshCredentialId", "SSH credential id cannot be blank", r.SSHCredentialID)
	if r.Port != nil && (*r.Port < 1 || *r.Port > 65535) {
		c.Add("port", "Port must be between 1 and 65535")
	}
	return c.Fields()
}

// SSHConfig returns the request as an SSH config; an omitted port means 22.
func (r *SCPDataStorageRequest) SSHConfig() model.SSHConfig {
	return model.SSHConfig{Host: r.HostName, Port: ptr.FromOr(r.Port, defaultSSHPort), LoginUser: r.LoginUser}
}

// SCPDataStorageResponse is the read model for a storage.
//
// The host and the account it is reached as are spelled out on the storage itself; the
// key is inlined as its safe summary — name and public key, never the private
// material, which the credential response type has no field for at all.
type SCPDataStorageResponse struct {
	DataID   string  `json:"dataId"`
	DataName *string `json:"dataName"`
	OwnerID  *string `json:"ownerId"`

	HostName *string `json:"hostName"`
	Port     *int    `json:"port"`

	LoginUser *string `json:"loginUser"`

	SSHCredentialID *string                        `json:"sshCredentialId"`
	SSHCredential   *creddto.SSHCredentialResponse `json:"sshCredential"`

	Permission *string `json:"permission,omitempty"`
}

func ToSCPDataStorageResponse(s *model.DataStorage) SCPDataStorageResponse {
	out := SCPDataStorageResponse{
		DataID:          s.ID,
		DataName:        s.Name,
		OwnerID:         s.OwnerID,
		HostName:        s.HostName,
		Port:            s.Port,
		LoginUser:       s.LoginUser,
		SSHCredentialID: s.SSHCredentialID,
	}
	if s.SSHCredential != nil {
		key := creddto.ToSSHCredentialResponse(s.SSHCredential)
		out.SSHCredential = &key
	}
	return out
}

// ToSCPDataStorageResponseWith is ToSCPDataStorageResponse with the caller's effective
// permission attached.
func ToSCPDataStorageResponseWith(s *model.DataStorage, permission string) SCPDataStorageResponse {
	out := ToSCPDataStorageResponse(s)
	out.Permission = &permission
	return out
}

func ToSCPDataStorageResponses(in []model.DataStorage) []SCPDataStorageResponse {
	out := make([]SCPDataStorageResponse, 0, len(in))
	for i := range in {
		out = append(out, ToSCPDataStorageResponse(&in[i]))
	}
	return out
}

// DataStorageRequest is the create/update payload of /data-storages; Config never holds a secret.
type DataStorageRequest struct {
	DataName *string         `json:"dataName"`
	Kind     string          `json:"kind"`
	Config   json.RawMessage `json:"config"`

	SSHCredentialID *string `json:"sshCredentialId"`
	CredentialID    *string `json:"credentialId"`
	Anonymous       bool    `json:"anonymous"`
}

// Validate implements httpx.Validator.
func (r *DataStorageRequest) Validate() []httpx.FieldError {
	var c httpx.Constraints
	c.NotBlankPtr("dataName", "Data name cannot be blank", r.DataName)
	c.NotBlank("kind", "Kind cannot be blank", r.Kind)
	if trimmed := bytes.TrimSpace(r.Config); len(trimmed) == 0 || trimmed[0] != '{' {
		c.Add("config", "Config must be a JSON object")
	}
	if r.SSHCredentialID != nil && strings.TrimSpace(*r.SSHCredentialID) == "" {
		c.Add("sshCredentialId", "SSH credential id cannot be blank")
	}
	if r.CredentialID != nil && strings.TrimSpace(*r.CredentialID) == "" {
		c.Add("credentialId", "Credential id cannot be blank")
	}
	n := 0
	for _, set := range []bool{r.SSHCredentialID != nil, r.CredentialID != nil, r.Anonymous} {
		if set {
			n++
		}
	}
	if n > 1 {
		c.Add("credentialId", "Give at most one of sshCredentialId, credentialId and anonymous")
	}
	return c.Fields()
}

// DataStorageResponse is the read model of /data-storages; credentials appear as public summaries.
type DataStorageResponse struct {
	DataID   string          `json:"dataId"`
	DataName *string         `json:"dataName"`
	OwnerID  *string         `json:"ownerId"`
	Kind     string          `json:"kind"`
	Config   json.RawMessage `json:"config"`

	SSHCredentialID *string                        `json:"sshCredentialId"`
	SSHCredential   *creddto.SSHCredentialResponse `json:"sshCredential"`
	CredentialID    *string                        `json:"credentialId"`
	Credential      *creddto.CredentialResponse    `json:"credential"`
	Anonymous       bool                           `json:"anonymous"`

	CreatedAt int64 `json:"createdAt"`
	UpdatedAt int64 `json:"updatedAt"`

	Permission *string `json:"permission,omitempty"`
}

// ToDataStorageResponseWith maps a storage and the caller's effective permission.
func ToDataStorageResponseWith(s *model.DataStorage, permission string) DataStorageResponse {
	out := ToDataStorageResponse(s)
	out.Permission = &permission
	return out
}

// ToDataStorageResponse maps a storage.
func ToDataStorageResponse(s *model.DataStorage) DataStorageResponse {
	out := DataStorageResponse{
		DataID:          s.ID,
		DataName:        s.Name,
		OwnerID:         s.OwnerID,
		Kind:            s.EffectiveKind(),
		Config:          s.EffectiveConfig(),
		SSHCredentialID: s.SSHCredentialID,
		CredentialID:    s.CredentialID,
		Anonymous:       s.Anonymous,
		CreatedAt:       s.CreatedAt,
		UpdatedAt:       s.UpdatedAt,
	}
	if s.SSHCredential != nil {
		key := creddto.ToSSHCredentialResponse(s.SSHCredential)
		out.SSHCredential = &key
	}
	if s.Credential != nil {
		c := creddto.ToCredentialResponse(s.Credential)
		out.Credential = &c
	}
	return out
}

// ToDataStorageResponses maps a list of storages.
func ToDataStorageResponses(in []model.DataStorage) []DataStorageResponse {
	out := make([]DataStorageResponse, 0, len(in))
	for i := range in {
		out = append(out, ToDataStorageResponse(&in[i]))
	}
	return out
}
