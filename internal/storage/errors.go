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

package storage

import (
	"context"
	"errors"
	"fmt"
)

// The closed set of errors a driver returns. Every driver error wraps exactly one.
var (
	ErrNotFound    = errors.New("not found")
	ErrPermission  = errors.New("permission denied")
	ErrAuth        = errors.New("authentication failed")
	ErrExists      = errors.New("already exists")
	ErrUnsupported = errors.New("not supported by this storage")
	ErrInvalid     = errors.New("invalid path")
	// ErrTransient is what tells a workflow activity to retry.
	ErrTransient = errors.New("temporarily unavailable")
)

var classes = []error{ErrNotFound, ErrPermission, ErrAuth, ErrExists, ErrUnsupported, ErrInvalid, ErrTransient}

// Error is a classified driver error. Its message names the operation, the path and the
// class only: provider errors can embed URLs, account names and signatures, so the cause
// is reachable through Unwrap for logs and never reaches a response.
type Error struct {
	Class error
	Op    string
	Path  string
	Err   error
}

func (e *Error) Error() string {
	msg := fmt.Sprintf("%s %q: %v", e.Op, e.Path, e.Class)
	if e.Path == "" {
		msg = fmt.Sprintf("%s: %v", e.Op, e.Class)
	}
	var reason Reason
	if errors.As(e.Err, &reason) {
		msg += " (" + string(reason) + ")"
	}
	return msg
}

// Reason is an explanation Airavata wrote itself, never a provider's text, so an Error
// may show it to a caller.
type Reason string

func (r Reason) Error() string { return string(r) }

// Unwrap exposes both the class and the cause to errors.Is and errors.As.
func (e *Error) Unwrap() []error { return []error{e.Class, e.Err} }

// Wrap classifies err as class. A context error is kept as itself, and an error that is
// already classified is returned unchanged.
func Wrap(class error, op, p string, err error) error {
	if err == nil {
		return nil
	}
	if Classify(err) != nil {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return &Error{Class: class, Op: op, Path: p, Err: err}
}

// Classify returns the class err belongs to, or nil if it is not a classified driver error.
func Classify(err error) error {
	for _, c := range classes {
		if errors.Is(err, c) {
			return c
		}
	}
	return nil
}
