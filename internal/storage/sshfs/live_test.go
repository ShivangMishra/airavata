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

package sshfs

import (
	"context"
	"errors"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	credmodel "github.com/apache/airavata/api/credentials/model"
	"github.com/apache/airavata/internal/ssh"
	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/storagetest"
)

// TestSCPLive checks, on a real host, what needs a real shell; each case gets a fresh rootPath.
func TestSCPLive(t *testing.T) {
	d, target := liveTarget(t)
	open := func(t *testing.T) *Store {
		return liveStore(t, d, target, strings.TrimSuffix(storagetest.RandomRoot("airavata-live"), "/"))
	}
	ctx := context.Background()

	t.Run("RelativeRootStartingWithADash", func(t *testing.T) {
		st := liveStore(t, d, target, strings.TrimSuffix(storagetest.RandomRoot("-airavata-dash"), "/"))
		mustWriteLive(t, st, "a.txt", "a")
		page, err := st.Browse(ctx, "", storage.BrowseOptions{})
		if err != nil || len(page.Objects) != 1 || page.Objects[0].Path != "a.txt" {
			t.Errorf("browse at root %s = %+v, %v; want a.txt", st.root, page, err)
		}
	})

	t.Run("HostErrorsAreClassified", func(t *testing.T) {
		st := open(t)
		if out, err := st.run(ctx, "env", "", `printf %s "$LC_ALL"`); err != nil || out != "C" {
			t.Errorf("LC_ALL of a command = %q, %v; want C", out, err)
		}
		r, err := st.stream(ctx, "env", `printf %s "$LC_ALL"`)
		if err != nil {
			t.Fatal(err)
		}
		out, err := io.ReadAll(r)
		r.Close()
		if err != nil || string(out) != "C" {
			t.Errorf("LC_ALL of a streamed command = %q, %v; want C", out, err)
		}
		if _, err := st.run(ctx, "probe", "", "exit 127"); !errors.Is(err, storage.ErrUnsupported) {
			t.Errorf("a command not found = %v, want ErrUnsupported", err)
		}
		mustWriteLive(t, st, "a.txt", "a")
		if _, err := st.NewWriter(ctx, "a.txt/b", storage.WriteOptions{Size: 1}); !errors.Is(err, storage.ErrInvalid) {
			t.Errorf("write below a file = %v, want ErrInvalid", err)
		}
		mustWriteLive(t, st, "dir/x", "x")
		if _, err := st.Hash(ctx, "dir", storage.SHA256); !errors.Is(err, storage.ErrInvalid) {
			t.Errorf("hash of a directory = %v, want ErrInvalid", err)
		}
	})

	t.Run("PermissionDeniedIsNotMissing", func(t *testing.T) {
		st := open(t)
		mustWriteLive(t, st, "locked/inner/out.dat", "x")
		st.chmod(t, "locked", "000")
		if _, err := st.Stat(ctx, "locked/inner/out.dat"); !errors.Is(err, storage.ErrPermission) {
			t.Errorf("stat below an unsearchable directory = %v, want ErrPermission", err)
		}
		if ok, err := st.DirExists(ctx, "locked/inner/"); ok || !errors.Is(err, storage.ErrPermission) {
			t.Errorf("DirExists below an unsearchable directory = %v, %v; want ErrPermission", ok, err)
		}
		if _, err := st.Hash(ctx, "locked/inner/out.dat", storage.SHA256); !errors.Is(err, storage.ErrPermission) {
			t.Errorf("hash below an unsearchable directory = %v, want ErrPermission", err)
		}
		if _, err := st.Stat(ctx, "missing.dat"); !errors.Is(err, storage.ErrNotFound) {
			t.Errorf("stat of a missing file = %v, want ErrNotFound", err)
		}
	})

	t.Run("RangeOfAnUnreadableFileFails", func(t *testing.T) {
		st := open(t)
		mustWriteLive(t, st, "part.bin", "0123456789")
		st.chmod(t, "part.bin", "000")
		for _, opts := range []storage.ReadOptions{{Offset: 2, Length: 4}, {Offset: 2}} {
			if got, err := readLive(st, "part.bin", opts); !errors.Is(err, storage.ErrPermission) {
				t.Errorf("range %+v of an unreadable file = %q, %v; want ErrPermission", opts, got, err)
			}
		}
		st.chmod(t, "part.bin", "600")
		if got, err := readLive(st, "part.bin", storage.ReadOptions{Offset: 2, Length: 100}); err != nil || string(got) != "23456789" {
			t.Errorf("range past the end = %q, %v; want the rest of the file", got, err)
		}
	})

	t.Run("ListingIsInByteOrder", func(t *testing.T) {
		st := open(t)
		for _, p := range []string{"b", "B", "a b", "a.b", "a/x", "a-b/y", "é"} {
			mustWriteLive(t, st, p, "x")
		}
		listed, err := listLive(t, st, "")
		var paths []string
		for _, info := range listed {
			paths = append(paths, info.Path)
		}
		if want := []string{"B", "a b", "a-b/y", "a.b", "a/x", "b", "é"}; err != nil || !slices.Equal(paths, want) {
			t.Errorf("listed %q, %v; want %q", paths, err, want)
		}
		page, err := st.Browse(ctx, "", storage.BrowseOptions{PageSize: 3})
		if err != nil || len(page.Objects) != 2 || page.Objects[0].Path != "B" || page.Objects[1].Path != "a b" ||
			len(page.Prefixes) != 1 || page.Prefixes[0] != "a-b/" || page.NextPageToken != "a-b/" {
			t.Fatalf("browse page 1 = %+v, %v", page, err)
		}
		page, err = st.Browse(ctx, "", storage.BrowseOptions{PageToken: page.NextPageToken})
		if err != nil || len(page.Objects) != 3 || page.Objects[0].Path != "a.b" || len(page.Prefixes) != 1 || page.Prefixes[0] != "a/" {
			t.Errorf("browse page 2 = %+v, %v", page, err)
		}
		mustWriteLive(t, st, "locked/z", "z")
		st.chmod(t, "locked", "000")
		if listed, err := listLive(t, st, ""); !errors.Is(err, storage.ErrPermission) {
			t.Errorf("listing a tree with an unreadable directory = %d entries, %v; want ErrPermission", len(listed), err)
		}
	})

	t.Run("SymlinksAreFollowed", func(t *testing.T) {
		st := open(t)
		mustWriteLive(t, st, "real.txt", "12345")
		mustWriteLive(t, st, "sub/x", "x")
		st.shell(t, "ln -s real.txt link.txt && ln -s sub sublink && ln -s . self && ln -s .. sub/up && "+
			"ln -s nowhere dangling && ln -s selfloop selfloop")
		listed, err := listLive(t, st, "")
		var got []string
		for _, info := range listed {
			got = append(got, info.Path+":"+strconv.FormatInt(info.Size, 10))
		}
		if want := []string{"link.txt:5", "real.txt:5", "sub/x:1", "sublink/x:1"}; err != nil || !slices.Equal(got, want) {
			t.Errorf("listed %q, %v; want %q (links followed, loops and dangling links skipped)", got, err, want)
		}
		page, err := st.Browse(ctx, "", storage.BrowseOptions{})
		got = nil
		for _, o := range page.Objects {
			got = append(got, o.Path)
		}
		got = append(got, page.Prefixes...)
		if want := []string{"link.txt", "real.txt", "sub/", "sublink/"}; err != nil || !slices.Equal(got, want) {
			t.Errorf("browsed %q, %v; want %q", got, err, want)
		}
		mustWriteLive(t, st, "sub/locked/y", "y")
		st.chmod(t, "sub/locked", "000")
		if _, err := listLive(t, st, ""); !errors.Is(err, storage.ErrPermission) {
			t.Errorf("listing with loops and an unreadable directory = %v, want ErrPermission", err)
		}
	})

	t.Run("MissingRoot", func(t *testing.T) {
		st := open(t)
		if page, err := st.Browse(ctx, "", storage.BrowseOptions{PageSize: 1}); !errors.Is(err, storage.ErrNotFound) {
			t.Errorf("browse of a missing root = %+v, %v; want ErrNotFound", page, err)
		}
		if page, err := st.Browse(ctx, "sub/", storage.BrowseOptions{}); err != nil || len(page.Objects)+len(page.Prefixes) != 0 {
			t.Errorf("browse below a missing root = %+v, %v; want an empty page", page, err)
		}
		mustWriteLive(t, st, "a.txt", "a")
		if page, err := st.Browse(ctx, "", storage.BrowseOptions{PageSize: 1}); err != nil || len(page.Objects) != 1 {
			t.Errorf("browse of the root once it exists = %+v, %v", page, err)
		}
		if page, err := st.Browse(ctx, "vanished/", storage.BrowseOptions{}); err != nil || len(page.Objects)+len(page.Prefixes) != 0 {
			t.Errorf("browse of a missing subdirectory = %+v, %v; want an empty page", page, err)
		}
	})

	t.Run("LeftoverPartFilesAreNotListed", func(t *testing.T) {
		st := open(t)
		mustWriteLive(t, st, "out/a.txt", "a")
		st.shell(t, "echo x > out/a.txt.airavata-part-0011aabb && echo x > b.airavata-part-ffffffff")
		listed, err := listLive(t, st, "")
		if err != nil || len(listed) != 1 || listed[0].Path != "out/a.txt" {
			t.Errorf("listed %+v, %v; want only out/a.txt", listed, err)
		}
		page, err := st.Browse(ctx, "out/", storage.BrowseOptions{})
		if err != nil || len(page.Objects) != 1 || page.Objects[0].Path != "out/a.txt" {
			t.Errorf("browsed %+v, %v; want only out/a.txt", page, err)
		}
	})

	t.Run("WriteGoesThroughASymlink", func(t *testing.T) {
		st := open(t)
		mustWriteLive(t, st, "shared/result.csv", "old")
		mustWriteLive(t, st, "runs/keep", "")
		st.shell(t, "ln -s ../shared/result.csv runs/result.csv && ln -s ../shared/new.csv runs/new.csv")
		mustWriteLive(t, st, "runs/result.csv", "new!")
		mustWriteLive(t, st, "runs/new.csv", "fresh")
		for p, want := range map[string]string{"shared/result.csv": "new!", "runs/result.csv": "new!", "shared/new.csv": "fresh"} {
			if got, err := readLive(st, p, storage.ReadOptions{}); err != nil || string(got) != want {
				t.Errorf("%s holds %q, %v; want %q", p, got, err, want)
			}
		}
		rp, _ := st.remote("link", "runs/result.csv")
		if out, err := st.run(ctx, "link", "", "[ -L "+ssh.ShellQuote(rp)+" ] && echo link"); err != nil || strings.TrimSpace(out) != "link" {
			t.Errorf("runs/result.csv is no longer a symlink: %q, %v", out, err)
		}
	})

	t.Run("StatHashAndDirExistsOnLinks", func(t *testing.T) {
		st := open(t)
		mustWriteLive(t, st, "f.txt", "hello")
		mustWriteLive(t, st, "d/x", "x")
		st.shell(t, "ln -s f.txt flink && ln -s d dlink && ln -s nowhere dangling && ln -s loop loop")
		const helloSum = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
		for _, p := range []string{"f.txt", "flink"} {
			if info, err := st.Stat(ctx, p); err != nil || info.Size != 5 {
				t.Errorf("stat %s = %+v, %v; want size 5", p, info, err)
			}
			if sum, err := st.Hash(ctx, p, storage.SHA256); err != nil || sum != helloSum {
				t.Errorf("hash %s = %q, %v", p, sum, err)
			}
		}
		for p, want := range map[string]error{"d": storage.ErrInvalid, "dlink": storage.ErrInvalid, "dangling": storage.ErrNotFound, "loop": storage.ErrNotFound} {
			if _, err := st.Stat(ctx, p); !errors.Is(err, want) {
				t.Errorf("stat %s = %v, want %v", p, err, want)
			}
			if _, err := st.Hash(ctx, p, storage.SHA256); !errors.Is(err, want) {
				t.Errorf("hash %s = %v, want %v", p, err, want)
			}
		}
		for p, want := range map[string]bool{"d/": true, "dlink/": true, "f.txt": false, "flink": false, "dangling": false, "loop": false, "missing/": false} {
			if ok, err := st.DirExists(ctx, p); ok != want || err != nil {
				t.Errorf("DirExists(%s) = %v, %v; want %v", p, ok, err, want)
			}
		}
	})

	t.Run("MtimeToTheNanosecond", func(t *testing.T) {
		st := open(t)
		mustWriteLive(t, st, "a.txt", "a")
		rp, _ := st.remote("touch", "a.txt")
		if _, err := st.run(ctx, "touch", "", "touch -d @1700000000.123456789 -- "+ssh.ShellQuote(rp)); err != nil {
			t.Fatal(err)
		}
		info, err := st.Stat(ctx, "a.txt")
		if err != nil || info.ModTime.UnixNano() != 1700000000123456789 {
			t.Fatalf("stat = %+v, %v; want the mtime to the nanosecond", info, err)
		}
		listed, err := listLive(t, st, "")
		if err != nil || len(listed) != 1 || listed[0].Revision != info.Revision || !listed[0].ModTime.Equal(info.ModTime) {
			t.Errorf("listed %+v, %v; want the revision stat gives, %q", listed, err, info.Revision)
		}
	})
}

// listLive lists prefix to the end.
func listLive(t *testing.T, st storage.Store, prefix string) ([]storage.ObjectInfo, error) {
	t.Helper()
	var out []storage.ObjectInfo
	for info, err := range st.List(context.Background(), prefix, storage.ListOptions{}) {
		if err != nil {
			return out, err
		}
		out = append(out, info)
	}
	return out, nil
}

// readLive reads p's range to the end, returning what arrived and the read's error.
func readLive(st storage.Store, p string, opts storage.ReadOptions) ([]byte, error) {
	r, _, err := st.NewReader(context.Background(), p, opts)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return io.ReadAll(r)
}

// shell runs command in the store's root directory.
func (s *Store) shell(t *testing.T, command string) {
	t.Helper()
	dir := s.root
	if !strings.HasPrefix(dir, "/") {
		dir = "./" + dir
	}
	if _, err := s.run(context.Background(), "shell", "", "cd -- "+ssh.ShellQuote(dir)+" && "+command); err != nil {
		t.Fatal(err)
	}
}

// chmod sets the mode of p under the store's root.
func (s *Store) chmod(t *testing.T, p, mode string) {
	t.Helper()
	rp, err := s.remote("chmod", p)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.run(context.Background(), "chmod", p, "chmod "+mode+" -- "+ssh.ShellQuote(rp)); err != nil {
		t.Fatal(err)
	}
}

// liveTarget is the host the AIRAVATA_TEST_SSH_* variables name; the test is skipped without one.
func liveTarget(t *testing.T) (*Driver, storage.Target) {
	host := os.Getenv("AIRAVATA_TEST_SSH_HOST")
	if host == "" {
		t.Skip("AIRAVATA_TEST_SSH_HOST not set")
	}
	key, err := os.ReadFile(os.Getenv("AIRAVATA_TEST_SSH_KEY_FILE"))
	if err != nil {
		t.Fatalf("read key: %v", err)
	}
	port, _ := strconv.Atoi(os.Getenv("AIRAVATA_TEST_SSH_PORT"))
	return SCP(ssh.NewGlobalSSHContext()), storage.Target{
		Config: Config{Host: host, Port: port, LoginUser: os.Getenv("AIRAVATA_TEST_SSH_USER"),
			RootPath: os.Getenv("AIRAVATA_TEST_SSH_ROOT")},
		Secret: credmodel.SSHCredential{ID: "test", PrivateKey: string(key)},
		Actor:  "conformance",
	}
}

// liveStore opens the host with rootPath root, under any configured one, and removes it afterwards.
func liveStore(t *testing.T, d *Driver, target storage.Target, root string) *Store {
	t.Helper()
	cfg := target.Config.(Config)
	if cfg.RootPath != "" {
		root = strings.TrimSuffix(cfg.RootPath, "/") + "/" + root
	}
	cfg.RootPath = root
	target.Config = cfg
	st, err := d.Open(context.Background(), target)
	if err != nil {
		t.Fatal(err)
	}
	dir := root
	if !strings.HasPrefix(dir, "/") {
		dir = "./" + dir
	}
	t.Cleanup(func() {
		st.(*Store).run(context.Background(), "cleanup", "", "chmod -R u+rwx -- "+ssh.ShellQuote(dir)+"; rm -rf -- "+ssh.ShellQuote(dir))
	})
	return st.(*Store)
}

func mustWriteLive(t *testing.T, st storage.Store, p, body string) {
	t.Helper()
	w, err := st.NewWriter(context.Background(), p, storage.WriteOptions{Size: int64(len(body))})
	if err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
	defer w.Abort()
	if _, err := w.Write([]byte(body)); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
	if _, err := w.Commit(); err != nil {
		t.Fatalf("commit %s: %v", p, err)
	}
}
