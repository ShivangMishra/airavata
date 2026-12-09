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

package model

import (
	"github.com/google/uuid"
	"gorm.io/gorm"

	iam "github.com/apache/airavata/api/iam/model"
)

// Kind names what a Credential's secret is and how it is used.
type Kind string

const (
	KindAWSAccessKey          Kind = "AWS_ACCESS_KEY"
	KindGCPServiceAccountKey  Kind = "GCP_SERVICE_ACCOUNT_KEY"
	KindAzureStorageSharedKey Kind = "AZURE_STORAGE_SHARED_KEY"
	KindAzureStorageSAS       Kind = "AZURE_STORAGE_SAS"
	KindAzureServicePrincipal Kind = "AZURE_SERVICE_PRINCIPAL"
)

// PublicAttrs are the non-secret attributes of a credential a response may show.
type PublicAttrs map[string]string

// Credential is a registered non-SSH secret: a cloud key, a SAS token, a service principal.
// Like SSHCredential it is owner-only and never shared; the secret is write-only.
type Credential struct {
	ID   string `gorm:"column:credential_id;primaryKey;type:varchar(36)" json:"credentialId"`
	Name string `gorm:"column:credential_name;type:varchar(255);not null" json:"credentialName"`
	Kind Kind   `gorm:"column:kind;type:varchar(48);not null" json:"kind"`

	// Secret is read and written only through service.SecretSource.
	Secret string `gorm:"column:secret;type:text;not null" json:"-"`

	Public    PublicAttrs `gorm:"column:public_attrs;type:text;serializer:json" json:"public"`
	ExpiresAt *int64      `gorm:"column:expires_at" json:"expiresAt,omitempty"`

	OwnerID string    `gorm:"column:owner_id;type:varchar(255);not null;index" json:"ownerId"`
	Owner   *iam.User `gorm:"references:ID;constraint:OnDelete:RESTRICT,OnUpdate:CASCADE" json:"-"`

	CreatedAt int64 `gorm:"column:created_at;not null;autoCreateTime:milli" json:"createdAt"`
	UpdatedAt int64 `gorm:"column:updated_at;not null;autoUpdateTime:milli" json:"updatedAt"`
}

// TableName returns the table backing Credential.
func (Credential) TableName() string { return "credentials" }

// BeforeCreate assigns a UUID when none was supplied.
func (c *Credential) BeforeCreate(*gorm.DB) error {
	if c.ID == "" {
		c.ID = uuid.NewString()
	}
	return nil
}

// OwnedBy reports whether userID registered this credential.
func (c *Credential) OwnedBy(userID string) bool {
	return c.OwnerID != "" && c.OwnerID == userID
}

// AWSAccessKey is the secret of an AWS_ACCESS_KEY credential.
type AWSAccessKey struct {
	AccessKeyID     string `json:"accessKeyId"`
	SecretAccessKey string `json:"secretAccessKey"`
	SessionToken    string `json:"sessionToken,omitempty"`
}

// GCPServiceAccountKey is the secret of a GCP_SERVICE_ACCOUNT_KEY credential: the JSON key file.
type GCPServiceAccountKey struct {
	JSON []byte `json:"-"`

	ClientEmail string `json:"client_email"`
	ProjectID   string `json:"project_id"`
}

// AzureStorageSharedKey is the secret of an AZURE_STORAGE_SHARED_KEY credential.
type AzureStorageSharedKey struct {
	AccountName string `json:"accountName"`
	AccountKey  string `json:"accountKey"`
}

// AzureStorageSAS is the secret of an AZURE_STORAGE_SAS credential.
type AzureStorageSAS struct {
	AccountName string `json:"accountName"`
	SASToken    string `json:"sasToken"`
}

// AzureServicePrincipal is the secret of an AZURE_SERVICE_PRINCIPAL credential.
type AzureServicePrincipal struct {
	TenantID     string `json:"tenantId"`
	ClientID     string `json:"clientId"`
	ClientSecret string `json:"clientSecret"`
}
