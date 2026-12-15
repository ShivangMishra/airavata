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
	"fmt"
	"slices"
	"strings"
	"unicode"
)

// Registry holds the drivers this server supports; the server's wiring builds it in one place.
type Registry struct {
	drivers map[Kind]Driver
}

// NewRegistry returns a registry of drivers. A later driver of the same kind replaces an earlier one.
func NewRegistry(drivers ...Driver) *Registry {
	r := &Registry{drivers: make(map[Kind]Driver, len(drivers))}
	for _, d := range drivers {
		r.drivers[d.Kind()] = d
	}
	return r
}

// Driver returns the driver for kind, or ErrUnsupported.
func (r *Registry) Driver(kind Kind) (Driver, error) {
	d, ok := r.drivers[kind]
	if !ok {
		return nil, fmt.Errorf("storage kind %q: %w", kind, ErrUnsupported)
	}
	return d, nil
}

// Kinds lists the supported kinds, sorted.
func (r *Registry) Kinds() []Kind {
	out := make([]Kind, 0, len(r.drivers))
	for k := range r.drivers {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// CleanPath validates p against kind's path rules.
func (r *Registry) CleanPath(kind Kind, p string) (string, error) {
	d, err := r.Driver(kind)
	if err != nil {
		return "", err
	}
	return CleanPath(p, d.PathRules())
}

// PathRules are the path forms a storage kind accepts.
type PathRules struct {
	// AllowAbsolute admits a leading "/" (SSH paths); object keys never have one.
	AllowAbsolute bool
	// MaxLen caps the path length in bytes.
	MaxLen int
	// CollapseSegments resolves empty and "." segments as POSIX does, instead of refusing them.
	CollapseSegments bool
	// AllowParentSegments passes ".." through to the host, for a storage with no root path to confine.
	AllowParentSegments bool
}

// CleanPath validates a path once, at the edge, against rules; a trailing "/" is kept and keys are never path.Clean'ed.
func CleanPath(p string, rules PathRules) (string, error) {
	invalid := func(why string) (string, error) {
		return "", &Error{Class: ErrInvalid, Op: "validate", Path: p, Err: Reason(why)}
	}
	if p == "" {
		return invalid("empty path")
	}
	if rules.MaxLen > 0 && len(p) > rules.MaxLen {
		return invalid("path too long")
	}
	if strings.IndexFunc(p, unicode.IsControl) >= 0 {
		return invalid("control character in path")
	}
	body := p
	if strings.HasPrefix(body, "/") {
		if !rules.AllowAbsolute {
			return invalid("absolute path")
		}
		body = body[1:]
	}
	if rules.CollapseSegments {
		p = collapse(p)
		body = strings.TrimPrefix(p, "/")
	}
	body = strings.TrimSuffix(body, "/")
	if body == "" {
		if p == "/" && rules.AllowAbsolute {
			return p, nil
		}
		return invalid("empty path")
	}
	for seg := range strings.SplitSeq(body, "/") {
		switch seg {
		case "":
			return invalid("empty path segment")
		case ".":
			return invalid("relative path segment")
		case "..":
			if !rules.AllowParentSegments {
				return invalid("relative path segment")
			}
		}
	}
	return p, nil
}

// collapse drops empty and "." segments as a POSIX path lookup does, keeping a leading and a trailing "/".
func collapse(p string) string {
	var segs []string
	for seg := range strings.SplitSeq(p, "/") {
		if seg != "" && seg != "." {
			segs = append(segs, seg)
		}
	}
	out := strings.Join(segs, "/")
	if strings.HasPrefix(p, "/") {
		out = "/" + out
	}
	if strings.HasSuffix(p, "/") && len(segs) > 0 {
		out += "/"
	}
	return out
}
