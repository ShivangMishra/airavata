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

// Package transfer plans and carries out transfers between stores: the planner picks a
// strategy, and the copy engine streams, verifies and records what it proved.
package transfer

import (
	"fmt"
	"slices"
	"strings"

	"github.com/apache/airavata/internal/storage"
)

// Strategy is how a staging task's bytes move.
type Strategy string

const (
	// Relay streams through an Airavata worker.
	Relay Strategy = "RELAY"
	// Direct has the compute side pull with signed URLs. Never chosen in this release.
	Direct Strategy = "DIRECT"
	// ServerCopy has the provider copy inside its own network.
	ServerCopy Strategy = "SERVER_COPY"
	// InPlace moves nothing: the output is registered where the job wrote it.
	InPlace Strategy = "IN_PLACE"
	// Mount moves nothing: the data is mounted read-only.
	Mount Strategy = "MOUNT"
)

// Valid reports whether s is a known strategy.
func (s Strategy) Valid() bool {
	switch s {
	case Relay, Direct, ServerCopy, InPlace, Mount:
		return true
	}
	return false
}

// Policy is what the administrator allows (AIRAVATA_TRANSFER_STRATEGIES).
type Policy struct {
	// Allowed lists the permitted strategies; empty allows all.
	Allowed []Strategy
}

// ParsePolicy reads a comma-separated strategy list; empty or "all" allows every strategy.
func ParsePolicy(v string) (Policy, error) {
	v = strings.TrimSpace(v)
	if v == "" || strings.EqualFold(v, "all") {
		return Policy{}, nil
	}
	var p Policy
	for f := range strings.SplitSeq(v, ",") {
		s := Strategy(strings.ToUpper(strings.TrimSpace(f)))
		if !s.Valid() {
			return Policy{}, fmt.Errorf("unknown transfer strategy %q", f)
		}
		p.Allowed = append(p.Allowed, s)
	}
	return p, nil
}

func (p Policy) allows(s Strategy) bool {
	return len(p.Allowed) == 0 || slices.Contains(p.Allowed, s)
}

// Endpoint is one side of a transfer as the planner sees it.
type Endpoint struct {
	Kind storage.Kind
	// Store is the opened store, asked for its abilities; nil when the server cannot reach it.
	Store storage.Store
	// Location identifies where the object lives (storage or work-area id and path), so
	// the planner can see that source and destination are the same place.
	Location string
}

// Plan picks the cheapest strategy the pair supports and the policy allows. DIRECT is
// never chosen until a staging API exists for the compute side to pull through.
func Plan(src, dst Endpoint, policy Policy) (Strategy, error) {
	if src.Location != "" && src.Location == dst.Location {
		if policy.allows(InPlace) {
			return InPlace, nil
		}
		return "", fmt.Errorf("source and destination are the same and %s is not allowed", InPlace)
	}
	if src.Store != nil && dst.Store != nil && src.Kind == dst.Kind && policy.allows(ServerCopy) {
		if _, ok := dst.Store.(storage.ServerSideCopier); ok {
			return ServerCopy, nil
		}
	}
	if src.Store != nil && dst.Store != nil && policy.allows(Relay) {
		return Relay, nil
	}
	return "", fmt.Errorf("no allowed transfer strategy between %s and %s", src.Kind, dst.Kind)
}
