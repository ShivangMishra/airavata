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
	"strings"
)

// BrowseOptions selects one page of a delimited listing.
type BrowseOptions struct {
	// PageToken is the NextPageToken of the previous page, or "" for the first.
	PageToken string
	PageSize  int
}

// BrowsePage is one level of a listing; each sub-prefix ends in "/".
type BrowsePage struct {
	Objects       []ObjectInfo
	Prefixes      []string
	NextPageToken string
}

// Browser is a store that lists one level natively (S3 delimiter, SSH directory); Browse uses it when present.
type Browser interface {
	Browse(ctx context.Context, prefix string, opts BrowseOptions) (BrowsePage, error)
}

// Browse lists one level under prefix, falling back to walking List (token: last path returned).
func Browse(ctx context.Context, st Store, prefix string, opts BrowseOptions) (BrowsePage, error) {
	if b, ok := st.(Browser); ok {
		return b.Browse(ctx, prefix, opts)
	}
	size := opts.PageSize
	if size <= 0 {
		size = 1000
	}
	var page BrowsePage
	seen := map[string]bool{}
	for info, err := range st.List(ctx, prefix, ListOptions{}) {
		if err != nil {
			return BrowsePage{}, err
		}
		entry := info.Path
		rest := strings.TrimPrefix(info.Path, prefix)
		dir := ""
		if i := strings.Index(rest, "/"); i >= 0 {
			dir = prefix + rest[:i+1]
			entry = dir
		}
		if entry <= opts.PageToken || seen[entry] {
			continue
		}
		if len(page.Objects)+len(page.Prefixes) == size {
			page.NextPageToken = page.last()
			return page, nil
		}
		if dir != "" {
			seen[dir] = true
			page.Prefixes = append(page.Prefixes, dir)
		} else {
			page.Objects = append(page.Objects, info)
		}
	}
	return page, nil
}

func (p BrowsePage) last() string {
	last := ""
	if n := len(p.Objects); n > 0 {
		last = p.Objects[n-1].Path
	}
	if n := len(p.Prefixes); n > 0 && p.Prefixes[n-1] > last {
		last = p.Prefixes[n-1]
	}
	return last
}
