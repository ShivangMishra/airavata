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

// Package transfer moves objects between stores: Plan picks a strategy, the Engine copies, verifies and records proof.
package transfer

import (
	"fmt"

	"github.com/apache/airavata/internal/storage"
)

// Strategy is how a transfer's bytes move.
type Strategy string

const (
	// Relay streams through an Airavata worker.
	Relay Strategy = "RELAY"
	// InPlace moves nothing: source and destination are the same place.
	InPlace Strategy = "IN_PLACE"
	// ServerCopy is a relay the destination made itself (S3 to S3 on one endpoint); recorded, never planned.
	ServerCopy Strategy = "SERVER_COPY"
)

// Endpoint is one side of a transfer as the planner sees it.
type Endpoint struct {
	Kind storage.Kind
	// Store is the opened store; nil when the server cannot reach it.
	Store storage.Store
	// Location names where the object lives (storage id and path), so Plan can see two endpoints are one place.
	Location string
}

// Plan picks how to move between src and dst: nothing when they are the same place, else a relay.
func Plan(src, dst Endpoint) (Strategy, error) {
	if src.Location != "" && src.Location == dst.Location {
		return InPlace, nil
	}
	if src.Store != nil && dst.Store != nil {
		return Relay, nil
	}
	return "", storage.Wrap(storage.ErrUnsupported, "plan", "",
		storage.Reason(fmt.Sprintf("no transfer strategy between %s and %s", src.Kind, dst.Kind)))
}
