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

// Package storagetest is the conformance suite every storage driver runs: what Airavata promises of a storage.
package storagetest

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/apache/airavata/internal/storage"
)

// Options tunes the suite for one driver.
type Options struct {
	// Root is prepended to every path the suite uses; each run should get a fresh one.
	Root string
	// LargeSize is the size of the large-object tests; 0 skips them.
	LargeSize int64
	// MissingRoot, when set, is a target whose bucket or root path does not exist.
	MissingRoot *storage.Target
}

// Run opens target with d and runs every conformance test against it.
func Run(t *testing.T, d storage.Driver, target storage.Target, opts Options) {
	t.Helper()
	ctx := context.Background()
	st, err := d.Open(ctx, target)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { st.Close() })
	p := func(name string) string { return opts.Root + name }

	t.Run("RoundTrip", func(t *testing.T) {
		data := []byte("hello, storage")
		mustWrite(t, st, p("round/trip.txt"), data)
		got, info := mustRead(t, st, p("round/trip.txt"), storage.ReadOptions{})
		if !bytes.Equal(got, data) {
			t.Fatalf("read %q, want %q", got, data)
		}
		if info.Size != int64(len(data)) {
			t.Errorf("reader size = %d, want %d", info.Size, len(data))
		}
		stat, err := st.Stat(ctx, p("round/trip.txt"))
		if err != nil {
			t.Fatalf("stat: %v", err)
		}
		if stat.Size != int64(len(data)) {
			t.Errorf("stat size = %d, want %d", stat.Size, len(data))
		}
		checkSums(t, stat.Checksums, data)
	})

	t.Run("RangeRead", func(t *testing.T) {
		mustWrite(t, st, p("range/obj"), []byte("0123456789"))
		got, _ := mustRead(t, st, p("range/obj"), storage.ReadOptions{Offset: 3, Length: 4})
		if string(got) != "3456" {
			t.Errorf("range read %q, want 3456", got)
		}
		got, _ = mustRead(t, st, p("range/obj"), storage.ReadOptions{Offset: 7})
		if string(got) != "789" {
			t.Errorf("open-ended range read %q, want 789", got)
		}
	})

	t.Run("ListWithPagination", func(t *testing.T) {
		var want []string
		for i := range 5 {
			name := p(fmt.Sprintf("list/dir/f%d", i))
			mustWrite(t, st, name, []byte{byte(i)})
			want = append(want, name)
		}
		mustWrite(t, st, p("list/other"), []byte("x"))
		var got []string
		for info, err := range st.List(ctx, p("list/dir/"), storage.ListOptions{PageSize: 2}) {
			if err != nil {
				t.Fatalf("list: %v", err)
			}
			got = append(got, info.Path)
			if info.Size != 1 || info.Revision == "" {
				t.Errorf("listed %+v, want size 1 and a revision", info)
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("listed %v, want %v", got, want)
		}
		for info, err := range st.List(ctx, p("list/missing/"), storage.ListOptions{}) {
			t.Errorf("listing a missing prefix yielded %+v, %v", info, err)
		}
	})

	t.Run("OverwriteIsAtomic", func(t *testing.T) {
		mustWrite(t, st, p("over/obj"), []byte("old"))
		w, err := st.NewWriter(ctx, p("over/obj"), storage.WriteOptions{Size: 3})
		if err != nil {
			t.Fatalf("writer: %v", err)
		}
		defer w.Abort()
		if _, err := w.Write([]byte("ne")); err != nil {
			t.Fatalf("write: %v", err)
		}
		if got, _ := mustRead(t, st, p("over/obj"), storage.ReadOptions{}); string(got) != "old" {
			t.Errorf("before commit read %q, want old", got)
		}
		if _, err := w.Write([]byte("w")); err != nil {
			t.Fatalf("write: %v", err)
		}
		if _, err := w.Commit(); err != nil {
			t.Fatalf("commit: %v", err)
		}
		if got, _ := mustRead(t, st, p("over/obj"), storage.ReadOptions{}); string(got) != "new" {
			t.Errorf("after commit read %q, want new", got)
		}
	})

	t.Run("AbortKeepsOldObject", func(t *testing.T) {
		mustWrite(t, st, p("abort/obj"), []byte("keep"))
		w, err := st.NewWriter(ctx, p("abort/obj"), storage.WriteOptions{Size: 10})
		if err != nil {
			t.Fatalf("writer: %v", err)
		}
		if _, err := w.Write([]byte("trunc")); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := w.Abort(); err != nil {
			t.Fatalf("abort: %v", err)
		}
		if got, _ := mustRead(t, st, p("abort/obj"), storage.ReadOptions{}); string(got) != "keep" {
			t.Errorf("after abort read %q, want keep", got)
		}
		w, err = st.NewWriter(ctx, p("abort/new"), storage.WriteOptions{Size: 10})
		if err != nil {
			t.Fatalf("writer: %v", err)
		}
		defer w.Abort()
		w.Write([]byte("trunc"))
		if err := w.Abort(); err != nil {
			t.Fatalf("abort: %v", err)
		}
		if _, err := st.Stat(ctx, p("abort/new")); !errors.Is(err, storage.ErrNotFound) {
			t.Errorf("aborted new object: stat err = %v, want ErrNotFound", err)
		}
		assertNoStrays(t, st, p("abort/"), []string{p("abort/obj")})
	})

	t.Run("FailingSourceNeverCommits", func(t *testing.T) {
		w, err := st.NewWriter(ctx, p("fail/obj"), storage.WriteOptions{Size: 8})
		if err != nil {
			t.Fatalf("writer: %v", err)
		}
		func() {
			defer w.Abort()
			if _, err := io.Copy(w, &failingReader{data: []byte("half"), err: errors.New("boom")}); err == nil {
				t.Fatal("copy from a failing reader succeeded")
			}
		}()
		if _, err := st.Stat(ctx, p("fail/obj")); !errors.Is(err, storage.ErrNotFound) {
			t.Errorf("stat after failed copy err = %v, want ErrNotFound", err)
		}
		assertNoStrays(t, st, p("fail/"), nil)
	})

	t.Run("CommitReportsChecksums", func(t *testing.T) {
		data := []byte("checksummed bytes")
		info := mustWrite(t, st, p("sums/obj"), data)
		checkSums(t, info.Checksums, data)
		if info.Size != int64(len(data)) {
			t.Errorf("commit size = %d, want %d", info.Size, len(data))
		}
	})

	t.Run("NotFoundIsClassified", func(t *testing.T) {
		if _, err := st.Stat(ctx, p("missing/obj")); !errors.Is(err, storage.ErrNotFound) {
			t.Errorf("stat err = %v, want ErrNotFound", err)
		}
		if _, _, err := st.NewReader(ctx, p("missing/obj"), storage.ReadOptions{}); !errors.Is(err, storage.ErrNotFound) {
			t.Errorf("read err = %v, want ErrNotFound", err)
		}
	})

	t.Run("PathEscapesAreRefused", func(t *testing.T) {
		bads := []string{"../escape", p("a/../../escape"), p("nul\x00byte"), ""}
		if d.PathRules().CollapseSegments {
			for _, same := range []string{p("a/./b"), p("a//b")} {
				if _, err := st.Stat(ctx, same); !errors.Is(err, storage.ErrNotFound) {
					t.Errorf("stat %q err = %v, want ErrNotFound for the collapsed path", same, err)
				}
			}
		} else {
			bads = append(bads, p("a/./b"), p("a//b"))
		}
		for _, bad := range bads {
			if _, err := st.Stat(ctx, bad); !errors.Is(err, storage.ErrInvalid) {
				t.Errorf("stat %q err = %v, want ErrInvalid", bad, err)
			}
			if _, err := st.NewWriter(ctx, bad, storage.WriteOptions{Size: 1}); !errors.Is(err, storage.ErrInvalid) {
				t.Errorf("writer %q err = %v, want ErrInvalid", bad, err)
			}
		}
	})

	t.Run("ZeroByteObject", func(t *testing.T) {
		mustWrite(t, st, p("zero/obj"), nil)
		got, info := mustRead(t, st, p("zero/obj"), storage.ReadOptions{})
		if len(got) != 0 || info.Size != 0 {
			t.Errorf("zero-byte object read %d bytes, size %d", len(got), info.Size)
		}
	})

	t.Run("UnusualKeys", func(t *testing.T) {
		for _, name := range []string{"with space", "ünïcødé", "plus+sign", "per%20cent", "quote'and\"dq", "semi;colon$x", "back\\slash"} {
			key := p("keys/" + name)
			mustWrite(t, st, key, []byte(name))
			if got, _ := mustRead(t, st, key, storage.ReadOptions{}); string(got) != name {
				t.Errorf("key %q read %q", name, got)
			}
		}
	})

	t.Run("ListingCarriesTheMode", func(t *testing.T) {
		w, err := st.NewWriter(ctx, p("mode/run.sh"), storage.WriteOptions{Size: 2, Mode: 0o750})
		if err != nil {
			t.Fatal(err)
		}
		defer w.Abort()
		w.Write([]byte("#!"))
		if _, err := w.Commit(); err != nil {
			t.Fatal(err)
		}
		stat, err := st.Stat(ctx, p("mode/run.sh"))
		if err != nil {
			t.Fatal(err)
		}
		for info, err := range st.List(ctx, p("mode/"), storage.ListOptions{}) {
			if err != nil || info.Mode != stat.Mode {
				t.Errorf("listed %+v, %v; want the mode Stat reports, %v", info, err, stat.Mode)
			}
		}
	})

	t.Run("Delete", func(t *testing.T) {
		mustWrite(t, st, p("del/obj"), []byte("x"))
		if err := st.Delete(ctx, p("del/obj")); err != nil {
			t.Fatalf("delete: %v", err)
		}
		if _, err := st.Stat(ctx, p("del/obj")); !errors.Is(err, storage.ErrNotFound) {
			t.Errorf("stat after delete err = %v, want ErrNotFound", err)
		}
	})

	if opts.LargeSize > 0 {
		t.Run("LargeObject", func(t *testing.T) {
			data := make([]byte, opts.LargeSize)
			rand.Read(data)
			mustWrite(t, st, p("large/obj"), data)
			got, _ := mustRead(t, st, p("large/obj"), storage.ReadOptions{})
			if !bytes.Equal(got, data) {
				t.Errorf("large object round trip differs (%d vs %d bytes)", len(got), len(data))
			}
		})
	}

	if mw, ok := st.(storage.MultipartWriter); ok && opts.LargeSize > 0 {
		t.Run("LargeObjectInParts", func(t *testing.T) {
			data := make([]byte, opts.LargeSize)
			rand.Read(data)
			limits := mw.PartLimits()
			part := max(limits.MinPartSize, 1)
			if limits.MaxParts > 0 {
				part = max(part, (opts.LargeSize+int64(limits.MaxParts)-1)/int64(limits.MaxParts))
			}
			w, err := mw.NewMultipartWriter(ctx, p("large/parts"), storage.WriteOptions{Size: opts.LargeSize})
			if err != nil {
				t.Fatalf("multipart writer: %v", err)
			}
			defer w.Abort()
			n := int((opts.LargeSize + part - 1) / part)
			for i := n - 1; i >= 0; i-- {
				chunk := data[int64(i)*part : min(int64(i+1)*part, opts.LargeSize)]
				if err := w.WritePart(ctx, i+1, bytes.NewReader(chunk), int64(len(chunk))); err != nil {
					t.Fatalf("part %d: %v", i+1, err)
				}
			}
			info, err := w.Commit(storage.Checksums{storage.CRC32C: crc32c(data)})
			if err != nil {
				t.Fatalf("commit: %v", err)
			}
			if info.Size != opts.LargeSize {
				t.Errorf("commit size = %d, want %d", info.Size, opts.LargeSize)
			}
			checkSums(t, info.Checksums, data)
			got, _ := mustRead(t, st, p("large/parts"), storage.ReadOptions{})
			if !bytes.Equal(got, data) {
				t.Errorf("object written in %d parts differs (%d vs %d bytes)", n, len(got), len(data))
			}
		})
	}

	t.Run("Browse", func(t *testing.T) {
		for _, name := range []string{"x", "d/y", "d/e/z"} {
			mustWrite(t, st, p("browse/"+name), []byte(name))
		}
		var got []string
		page := storage.BrowseOptions{PageSize: 1}
		for range 10 {
			out, err := storage.Browse(ctx, st, p("browse/"), page)
			if err != nil {
				t.Fatalf("browse: %v", err)
			}
			for _, o := range out.Objects {
				got = append(got, o.Path)
				if o.Size != 1 {
					t.Errorf("browsed %+v, want size 1", o)
				}
			}
			got = append(got, out.Prefixes...)
			if page.PageToken = out.NextPageToken; page.PageToken == "" {
				break
			}
		}
		slices.Sort(got)
		if want := []string{p("browse/d/"), p("browse/x")}; !slices.Equal(got, want) {
			t.Errorf("browsed %v, want %v", got, want)
		}
		out, err := storage.Browse(ctx, st, p("browse/missing/"), storage.BrowseOptions{})
		if err != nil || len(out.Objects)+len(out.Prefixes) != 0 {
			t.Errorf("browsing a missing prefix = %+v, %v; want an empty page", out, err)
		}
	})

	if h, ok := st.(storage.Hasher); ok {
		t.Run("Hash", func(t *testing.T) {
			data := []byte("hash me")
			mustWrite(t, st, p("hash/obj"), data)
			sum, err := h.Hash(ctx, p("hash/obj"), storage.SHA256)
			want := sha256.Sum256(data)
			if err != nil || sum != hex.EncodeToString(want[:]) {
				t.Errorf("hash = %q, %v; want %x", sum, err, want)
			}
			if sum, err := h.Hash(ctx, p("hash/obj"), storage.MD5); err == nil {
				if md := md5.Sum(data); sum != hex.EncodeToString(md[:]) {
					t.Errorf("md5 = %q, want %x", sum, md)
				}
			} else if !errors.Is(err, storage.ErrUnsupported) {
				t.Errorf("md5 err = %v, want a value or ErrUnsupported", err)
			}
		})
		t.Run("HashOfAMissingObject", func(t *testing.T) {
			if _, err := h.Hash(ctx, p("hash/missing"), storage.SHA256); !errors.Is(err, storage.ErrNotFound) {
				t.Errorf("hash of a missing object err = %v, want ErrNotFound", err)
			}
		})
	}

	if ds, ok := st.(storage.DirStatter); ok {
		t.Run("DirExists", func(t *testing.T) {
			mustWrite(t, st, p("dirs/a/f"), []byte("f"))
			for path, want := range map[string]bool{p("dirs/a"): true, p("dirs/a/"): true, p("dirs/missing"): false, p("dirs/a/f"): false} {
				if got, err := ds.DirExists(ctx, path); err != nil || got != want {
					t.Errorf("DirExists(%q) = %v, %v; want %v", path, got, err, want)
				}
			}
		})
	}

	t.Run("UnknownSizeStreamsOrIsRefused", func(t *testing.T) {
		w, err := st.NewWriter(ctx, p("unknown/obj"), storage.WriteOptions{Size: -1})
		if errors.Is(err, storage.ErrUnsupported) {
			return
		}
		if err != nil {
			t.Fatalf("writer of unknown size: %v, want one or ErrUnsupported", err)
		}
		defer w.Abort()
		if _, err := w.Write([]byte("streamed")); err != nil {
			t.Fatalf("write: %v", err)
		}
		if _, err := w.Commit(); err != nil {
			t.Fatalf("commit: %v", err)
		}
		if got, _ := mustRead(t, st, p("unknown/obj"), storage.ReadOptions{}); string(got) != "streamed" {
			t.Errorf("read %q, want streamed", got)
		}
	})

	t.Run("FileAndDirectoryAtOnePath", func(t *testing.T) {
		for _, order := range [][2]string{{"clash/a", "clash/a/b"}, {"clash2/a/b", "clash2/a"}} {
			mustWrite(t, st, p(order[0]), []byte("first"))
			w, err := st.NewWriter(ctx, p(order[1]), storage.WriteOptions{Size: 6})
			if err == nil {
				defer w.Abort()
				w.Write([]byte("second"))
				_, err = w.Commit()
			}
			switch {
			case err == nil:
				for _, name := range order {
					mustRead(t, st, p(name), storage.ReadOptions{})
				}
			case !errors.Is(err, storage.ErrInvalid) && !errors.Is(err, storage.ErrExists):
				t.Errorf("writing %q beside %q = %v, want success or a permanent ErrInvalid/ErrExists", order[1], order[0], err)
			}
		}
	})

	if opts.MissingRoot != nil {
		t.Run("MissingRoot", func(t *testing.T) {
			missing, err := d.Open(ctx, *opts.MissingRoot)
			if err != nil {
				if !errors.Is(err, storage.ErrNotFound) {
					t.Errorf("open of a missing root = %v, want success or ErrNotFound", err)
				}
				return
			}
			defer missing.Close()
			if _, err := storage.Browse(ctx, missing, "", storage.BrowseOptions{PageSize: 1}); !errors.Is(err, storage.ErrNotFound) {
				t.Errorf("browse of a missing root = %v, want ErrNotFound", err)
			}
			if _, err := missing.Stat(ctx, "obj"); !errors.Is(err, storage.ErrNotFound) {
				t.Errorf("stat under a missing root = %v, want ErrNotFound", err)
			}
		})
	}
}

func mustWrite(t *testing.T, st storage.Store, p string, data []byte) storage.ObjectInfo {
	t.Helper()
	w, err := st.NewWriter(context.Background(), p, storage.WriteOptions{Size: int64(len(data))})
	if err != nil {
		t.Fatalf("writer %q: %v", p, err)
	}
	defer w.Abort()
	if _, err := w.Write(data); err != nil {
		t.Fatalf("write %q: %v", p, err)
	}
	info, err := w.Commit()
	if err != nil {
		t.Fatalf("commit %q: %v", p, err)
	}
	return info
}

func mustRead(t *testing.T, st storage.Store, p string, opts storage.ReadOptions) ([]byte, storage.ObjectInfo) {
	t.Helper()
	r, info, err := st.NewReader(context.Background(), p, opts)
	if err != nil {
		t.Fatalf("reader %q: %v", p, err)
	}
	defer r.Close()
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read %q: %v", p, err)
	}
	return data, info
}

func checkSums(t *testing.T, sums storage.Checksums, data []byte) {
	t.Helper()
	sha, md := sha256.Sum256(data), md5.Sum(data)
	want := storage.Checksums{storage.SHA256: hex.EncodeToString(sha[:]), storage.MD5: hex.EncodeToString(md[:]), storage.CRC32C: crc32c(data)}
	for algo, v := range sums {
		if w, known := want[algo]; !known {
			t.Errorf("reported a %s checksum, which Airavata does not know", algo)
		} else if v != w {
			t.Errorf("reported %s %s does not match the bytes", algo, v)
		}
	}
}

func crc32c(data []byte) string {
	return base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint32(nil, crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))))
}

func assertNoStrays(t *testing.T, st storage.Store, prefix string, want []string) {
	t.Helper()
	var got []string
	for info, err := range st.List(context.Background(), prefix, storage.ListOptions{}) {
		if errors.Is(err, storage.ErrUnsupported) {
			return
		}
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		got = append(got, info.Path)
	}
	if !slices.Equal(got, want) {
		t.Errorf("objects under %q = %v, want %v (no part files may remain)", prefix, got, want)
	}
}

type failingReader struct {
	data []byte
	err  error
}

func (r *failingReader) Read(b []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, r.err
	}
	n := copy(b, r.data)
	r.data = r.data[n:]
	return n, nil
}

// RandomRoot returns a fresh path prefix for one suite run.
func RandomRoot(base string) string {
	var b [6]byte
	rand.Read(b[:])
	return strings.TrimSuffix(base, "/") + "/conformance-" + hex.EncodeToString(b[:]) + "/"
}
