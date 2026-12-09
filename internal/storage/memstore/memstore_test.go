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

package memstore_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/memstore"
	"github.com/apache/airavata/internal/storage/storagetest"
)

func TestMemstoreConformance(t *testing.T) {
	d := memstore.New()
	storagetest.Run(t, d, storage.Target{Config: memstore.Config{Bucket: "b"}}, storagetest.Options{
		Root:      "root/",
		LargeSize: 6 << 20,
	})
}

func TestMemstoreConformanceInParts(t *testing.T) {
	d := memstore.New()
	d.Limits = &storage.PartLimits{MinPartSize: 1 << 20, MaxParts: 100, MaxObjectSize: 1 << 30, Threshold: 2 << 20}
	storagetest.Run(t, d, storage.Target{Config: memstore.Config{Bucket: "b"}}, storagetest.Options{
		Root:      "root/",
		LargeSize: 3<<20 + 17,
	})
}

func TestMemstoreHostConformance(t *testing.T) {
	d := memstore.NewHost()
	storagetest.Run(t, d, storage.Target{Config: memstore.Config{Bucket: "h"}}, storagetest.Options{
		Root:      "/home/u/",
		LargeSize: 3 << 20,
	})
}

func TestMemstoreConformanceWithPrefix(t *testing.T) {
	d := memstore.New()
	storagetest.Run(t, d, storage.Target{Config: memstore.Config{Bucket: "b", Prefix: "confined/"}}, storagetest.Options{Root: "r/"})
	for _, k := range d.Bucket("b").Keys() {
		if len(k) < len("confined/") || k[:len("confined/")] != "confined/" {
			t.Errorf("key %q escaped the storage prefix", k)
		}
	}
}

func openStore(t *testing.T, d *memstore.Driver) storage.Store {
	t.Helper()
	st, err := d.Open(context.Background(), storage.Target{Config: memstore.Config{Bucket: "b"}})
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func write(st storage.Store, p, body string, size int64) (storage.ObjectInfo, error) {
	w, err := st.NewWriter(context.Background(), p, storage.WriteOptions{Size: size})
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	defer w.Abort()
	if _, err := w.Write([]byte(body)); err != nil {
		return storage.ObjectInfo{}, err
	}
	return w.Commit()
}

// A memstore claims only what S3 would: the CRC32C it checked on the write, never a SHA-256,
// and keys are relative and opaque.
func TestMemstoreBehavesAsS3(t *testing.T) {
	st := openStore(t, memstore.New())
	info, err := write(st, "a", "abc", -1)
	if err != nil {
		t.Fatalf("a write of unknown size: %v", err)
	}
	if _, ok := info.Checksums[storage.SHA256]; ok || info.Checksums[storage.CRC32C] == "" {
		t.Errorf("commit checksums = %v, want CRC32C only", info.Checksums)
	}
	if _, err := write(st, "a/b", "under", 5); err != nil {
		t.Errorf("a key under another key: %v, want both kept as S3 does", err)
	}
	for _, bad := range []string{"/abs", "a//b", "a/./b"} {
		if _, err := st.Stat(context.Background(), bad); !errors.Is(err, storage.ErrInvalid) {
			t.Errorf("stat %q = %v, want ErrInvalid", bad, err)
		}
	}
	if _, ok := st.(storage.Hasher); ok {
		t.Error("an S3-like store hashes in place")
	}
}

// A host memstore needs each write's size, keeps a file and a directory apart, reports no
// checksum but hashes in place, and collapses empty and "." segments, as an SSH host does.
func TestMemstoreHostBehavesAsAnSSHHost(t *testing.T) {
	ctx := context.Background()
	st := openStore(t, memstore.NewHost())
	if _, err := write(st, "/u/a", "abc", -1); !errors.Is(err, storage.ErrUnsupported) {
		t.Errorf("a write of unknown size = %v, want ErrUnsupported", err)
	}
	info, err := write(st, "/u/a", "abc", 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(info.Checksums) != 0 {
		t.Errorf("commit checksums = %v, want none", info.Checksums)
	}
	if _, err := write(st, "/u/a/b", "under", 5); !errors.Is(err, storage.ErrInvalid) {
		t.Errorf("a file under a file = %v, want ErrInvalid", err)
	}
	if _, err := write(st, "/u", "dir", 3); !errors.Is(err, storage.ErrInvalid) {
		t.Errorf("a file over a directory = %v, want ErrInvalid", err)
	}
	if got, err := st.Stat(ctx, "/u//./a"); err != nil || got.Size != 3 {
		t.Errorf("stat through empty and . segments = %+v, %v", got, err)
	}
	if sum, err := st.(storage.Hasher).Hash(ctx, "/u/a", storage.SHA256); err != nil || !strings.HasPrefix(sum, "ba7816bf") {
		t.Errorf("hash = %q, %v", sum, err)
	}
	if ok, err := st.(storage.DirStatter).DirExists(ctx, "/u"); !ok || err != nil {
		t.Errorf("DirExists(/u) = %v, %v", ok, err)
	}
	if _, ok := st.(storage.ServerSideCopier); ok {
		t.Error("an SSH-like store copies server side")
	}
}
