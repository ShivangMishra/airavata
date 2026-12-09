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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/airavata/internal/ssh"
	"github.com/apache/airavata/internal/storage"
	"github.com/apache/airavata/internal/storage/storagetest"
)

func TestParseFindRecord(t *testing.T) {
	info, ok := parseFindRecord("42 1700000000.1234567890 sub/name with space", "out/")
	if !ok || info.Path != "out/sub/name with space" || info.Size != 42 || info.Revision != "42-1700000000.123456789" {
		t.Fatalf("parsed %+v, %v", info, ok)
	}
	for _, bad := range []string{"", "42", "x 1 a", "42 y a", "42 1.0 ", "42 1.x a"} {
		if _, ok := parseFindRecord(bad, ""); ok {
			t.Errorf("parsed malformed record %q", bad)
		}
	}
}

// Same-size writes within one second get different revisions, and find and stat agree on them.
func TestRevisionHasNanoseconds(t *testing.T) {
	a, err1 := parseStat("x", "file 3 1700000000.500000000 644")
	b, err2 := parseStat("x", "file 3 1700000000.700000000 644")
	if err1 != nil || err2 != nil || a.Revision == b.Revision || a.ModTime.Nanosecond() != 500000000 {
		t.Fatalf("revisions %q and %q (%v, %v), want different, and a's mtime .5 s", a.Revision, b.Revision, err1, err2)
	}
	listed, _ := parseFindRecord("3 1700000000.5000000000 x", "")
	if listed.Revision != a.Revision || !listed.ModTime.Equal(a.ModTime) {
		t.Errorf("find's revision %q, stat's %q; want equal", listed.Revision, a.Revision)
	}
	whole, err := parseStat("x", "file 3 1700000000 644")
	if err != nil || whole.Revision != "3-1700000000" {
		t.Errorf("revision of a whole-second mtime = %q, %v; want the earlier format 3-1700000000", whole.Revision, err)
	}
}

func TestParseConfigIsStrict(t *testing.T) {
	d := SCP(nil)
	cfg, err := d.ParseConfig(json.RawMessage(`{"host":"h","loginUser":"u"}`))
	if err != nil || cfg.(Config).Port != 22 {
		t.Fatalf("config = %+v, %v; want port defaulted to 22", cfg, err)
	}
	for _, raw := range []string{`{"host":"h"}`, `{"host":"h","loginUser":"u","password":"x"}`, `{"host":"h","loginUser":"u","rootPath":"/a/../b"}`,
		`{"host":"h","loginUser":"u","rootPath":"./"}`} {
		if _, err := d.ParseConfig(json.RawMessage(raw)); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}

// A rootPath with empty or "." segments names the same directory, as paths under it do.
func TestRootPathSegmentsAreCollapsed(t *testing.T) {
	d := SCP(nil)
	for in, want := range map[string]string{"/scratch//u": "/scratch/u", "/scratch/./u/": "/scratch/u/", "lab//x": "lab/x", "/data/lab": "/data/lab"} {
		cfg, err := d.ParseConfig(json.RawMessage(`{"host":"h","loginUser":"u","rootPath":"` + in + `"}`))
		if err != nil || cfg.(Config).RootPath != want {
			t.Errorf("rootPath %q parsed as %+v, %v; want %q", in, cfg, err, want)
		}
	}
}

// A storage with a root path confines every path under it and refuses absolute ones.
// A relative path is anchored, so a name like "-n" cannot be taken for an option by
// stat, tail, sha256sum or scp.
func TestRelativePathsAreAnchored(t *testing.T) {
	s := &Store{rules: SCP(nil).PathRules()}
	if got, _ := s.remote("x", "-n"); got != "./-n" {
		t.Errorf("remote(-n) = %q, want ./-n", got)
	}
	if got, _ := s.remote("x", "/abs/-n"); got != "/abs/-n" {
		t.Errorf("remote(/abs/-n) = %q", got)
	}
	s.root = "-lab"
	if got, _ := s.remote("x", "a"); got != "./-lab/a" {
		t.Errorf("remote(a) under root -lab = %q, want ./-lab/a", got)
	}
}

// Listing at the root itself must anchor a relative root too, or find reads "-lab" as an option.
func TestListingAtARelativeRootIsAnchored(t *testing.T) {
	s := &Store{root: "-lab", rules: SCP(nil).PathRules()}
	for prefix, want := range map[string]string{"": "'./-lab/'", "name": "'./-lab/'", "sub/": "'./-lab/sub/'"} {
		if _, q, err := s.listDir(prefix); err != nil || q != want {
			t.Errorf("listDir(%q) = %s, %v; want %s", prefix, q, err, want)
		}
	}
	s.root = "lab"
	if _, q, _ := s.listDir(""); q != "'./lab/'" {
		t.Errorf("listDir under root lab = %s, want './lab/'", q)
	}
	s.root = "/data/lab"
	if _, q, _ := s.listDir(""); q != "'/data/lab/'" {
		t.Errorf("listDir under root /data/lab = %s", q)
	}
}

// Empty and "." segments name the same file on the host, so paths an earlier release
// accepted, and work areas under a root ending in "/", still resolve.
func TestEmptyAndDotSegmentsAreCollapsed(t *testing.T) {
	s := &Store{rules: SCP(nil).PathRules()}
	for in, want := range map[string]string{
		"/scratch/u//p1/in": "/scratch/u/p1/in",
		"/scratch/./u/p1/":  "/scratch/u/p1/",
		"./x":               "./x",
		"a//b/":             "./a/b/",
		"/home/u/x":         "/home/u/x",
	} {
		if got, err := s.remote("x", in); err != nil || got != want {
			t.Errorf("remote(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	if _, err := s.remote("x", "./"); !errors.Is(err, storage.ErrInvalid) {
		t.Errorf(`remote("./") err = %v, want ErrInvalid`, err)
	}
}

// Without a rootPath a ".." goes to the host as master's scp sent it; under one it could
// climb out, so it is refused, with the reason.
func TestParentSegmentsNeedNoRootPath(t *testing.T) {
	s := &Store{rules: SCP(nil).PathRules()}
	for in, want := range map[string]string{"/data/../shared/x": "/data/../shared/x", "a/../b": "./a/../b"} {
		if got, err := s.remote("x", in); err != nil || got != want {
			t.Errorf("remote(%q) without a root = %q, %v; want %q", in, got, err, want)
		}
	}
	s.root = "/data/lab"
	_, err := s.remote("x", "../other/x")
	if why := storage.Reason(""); !errors.Is(err, storage.ErrInvalid) || !errors.As(err, &why) || why != "relative path segment" {
		t.Errorf("remote(../other/x) under a root: %v, want ErrInvalid naming the segment", err)
	}
	d := SCP(nil)
	if err := d.CheckPath(Config{RootPath: "lab"}, "/abs/x"); err == nil || !strings.Contains(err.Error(), "absolute path on a storage with a root path") {
		t.Errorf("CheckPath of an absolute path under a root: %v", err)
	}
	if err := d.CheckPath(Config{}, "/data/../x"); err != nil {
		t.Errorf("CheckPath of .. without a root: %v", err)
	}
}

func TestRootPathConfinement(t *testing.T) {
	s := &Store{root: "/data/lab", rules: SCP(nil).PathRules()}
	if got, err := s.remote("x", "a/b"); err != nil || got != "/data/lab/a/b" {
		t.Errorf("remote(a/b) = %q, %v", got, err)
	}
	for _, bad := range []string{"/etc/passwd", "../x", "a/../../x"} {
		if _, err := s.remote("x", bad); !errors.Is(err, storage.ErrInvalid) {
			t.Errorf("remote(%q) err = %v, want ErrInvalid", bad, err)
		}
	}
}

// TestSCPConformance runs the conformance suite against a real SSH host, such as the
// mock cluster in dev-tools/compose (profile slurm):
//
//	AIRAVATA_TEST_SSH_HOST=localhost AIRAVATA_TEST_SSH_PORT=12222 AIRAVATA_TEST_SSH_USER=slurmuser \
//	AIRAVATA_TEST_SSH_KEY_FILE=$PWD/dev-tools/compose/mock-slurm/keys/id_ed25519 \
//	AIRAVATA_TEST_SSH_ROOT=/home/slurmuser/scratch go test ./internal/storage/sshfs/
func TestSCPConformance(t *testing.T) {
	d, target := liveTarget(t)
	root := storagetest.RandomRoot("airavata-test")
	// Under a rootPath, as a shared storage is, so ".." must be refused; without one it goes to the host.
	if cfg := target.Config.(Config); cfg.RootPath == "" {
		cfg.RootPath = "airavata-conformance"
		target.Config = cfg
	}
	missing := target
	missingCfg := target.Config.(Config)
	missingCfg.RootPath = strings.TrimSuffix(missingCfg.RootPath, "/") + "/" + strings.TrimSuffix(root, "/") + "-missing"
	missing.Config = missingCfg
	storagetest.Run(t, d, target, storagetest.Options{Root: root, LargeSize: 3 << 20, MissingRoot: &missing})

	st, _ := d.Open(context.Background(), target)
	// List leaves part files out, so the suite's stray check is repeated with find itself.
	rp, _ := st.(*Store).remote("find", root)
	if out, err := st.(*Store).run(context.Background(), "find", root, "find "+ssh.ShellQuote(rp)+" -name '*"+partMarker+"*'"); err != nil || out != "" {
		t.Errorf("part files left by the conformance suite: %q, %v", out, err)
	}
	checkLiveDirectories(t, st, storagetest.RandomRoot("airavata-browse"))
	checkLiveModesAndLinks(t, st.(*Store), storagetest.RandomRoot("airavata-modes"))
}

// checkLiveModesAndLinks checks a written file's mode, an overwrite keeping it, and stat through a symlink.
func checkLiveModesAndLinks(t *testing.T, st *Store, root string) {
	ctx := context.Background()
	write := func(p, body string, mode fs.FileMode) {
		t.Helper()
		w, err := st.NewWriter(ctx, p, storage.WriteOptions{Size: int64(len(body)), Mode: mode})
		if err != nil {
			t.Fatal(err)
		}
		defer w.Abort()
		if _, err := w.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	write(root+"/run.sh", "#!/bin/sh\n", 0o750)
	if info, err := st.Stat(ctx, root+"/run.sh"); err != nil || info.Mode != 0o750 {
		t.Errorf("staged file = %+v, %v; want mode 0750", info, err)
	}
	write(root+"/run.sh", "#!/bin/bash\n", 0)
	if info, err := st.Stat(ctx, root+"/run.sh"); err != nil || info.Mode != 0o750 || info.Size != 12 {
		t.Errorf("overwritten file = %+v, %v; want mode 0750 kept and the new size", info, err)
	}
	write(root+"/new.txt", "x", 0)
	if info, err := st.Stat(ctx, root+"/new.txt"); err != nil || info.Mode != 0o600 {
		t.Errorf("new upload = %+v, %v; want mode 0600", info, err)
	}
	rp, _ := st.remote("link", root+"/run.sh")
	if _, err := st.run(ctx, "link", root, "ln -s run.sh "+ssh.ShellQuote(rp+".link")); err != nil {
		t.Fatal(err)
	}
	if info, err := st.Stat(ctx, root+"/run.sh.link"); err != nil || info.Size != 12 || info.Mode != 0o750 {
		t.Errorf("stat through a symlink = %+v, %v; want the target's size 12 and mode 0750", info, err)
	}
}

// checkLiveDirectories checks Browse resuming from a file token, "//" paths and writes over a directory on a real host.
func checkLiveDirectories(t *testing.T, st storage.Store, root string) {
	ctx := context.Background()
	for _, p := range []string{"a.txt", "c.txt", "sub/b.txt"} {
		w, err := st.NewWriter(ctx, root+"/"+p, storage.WriteOptions{Size: int64(len(p))})
		if err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
		w.Write([]byte(p))
		if _, err := w.Commit(); err != nil {
			t.Fatalf("commit %s: %v", p, err)
		}
		t.Cleanup(func() { st.Delete(ctx, root+"/"+p) })
	}
	page, err := st.(storage.Browser).Browse(ctx, root+"/", storage.BrowseOptions{PageSize: 2})
	if err != nil || len(page.Objects) != 2 || page.Objects[1].Path != root+"/c.txt" || len(page.Prefixes) != 0 || page.NextPageToken != root+"/c.txt" {
		t.Fatalf("browse page 1 = %+v, %v", page, err)
	}
	page, err = st.(storage.Browser).Browse(ctx, root+"/", storage.BrowseOptions{PageSize: 2, PageToken: page.NextPageToken})
	if err != nil || len(page.Objects) != 0 || len(page.Prefixes) != 1 || page.Prefixes[0] != root+"/sub/" || page.NextPageToken != "" {
		t.Fatalf("browse page 2 = %+v, %v", page, err)
	}
	if _, err := st.Stat(ctx, root+"//sub/./b.txt"); err != nil {
		t.Errorf("stat through // and . segments: %v", err)
	}

	w, err := st.NewWriter(ctx, root+"/sub", storage.WriteOptions{Size: 1})
	if err != nil {
		t.Fatalf("write over sub/: %v", err)
	}
	w.Write([]byte("x"))
	if _, err := w.Commit(); !errors.Is(err, storage.ErrInvalid) {
		t.Errorf("commit over a directory = %v, want ErrInvalid", err)
	}
	if page, _ := st.(storage.Browser).Browse(ctx, root+"/sub/", storage.BrowseOptions{}); len(page.Objects) != 1 {
		t.Errorf("sub/ after the refused write holds %+v, want only b.txt", page.Objects)
	}

	slash := root + "/back\\slash"
	w, err = st.NewWriter(ctx, slash, storage.WriteOptions{Size: 1})
	if err != nil {
		t.Fatalf("write %s: %v", slash, err)
	}
	w.Write([]byte("x"))
	if _, err := w.Commit(); err != nil {
		t.Fatalf("commit %s: %v", slash, err)
	}
	t.Cleanup(func() { st.Delete(ctx, slash) })
	const sumOfX = "2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881"
	if sum, err := st.(storage.Hasher).Hash(ctx, slash, storage.SHA256); err != nil || sum != sumOfX {
		t.Errorf("hash of a name with a backslash = %q, %v", sum, err)
	}
}

// Browse pages one directory in the host's order: directories as prefixes ending in "/", files as objects.
func TestBrowsePageFromOneDirectory(t *testing.T) {
	records := "f 5 1700000001.0 a.txt\x00d 4096 1700000000.0 alpha/\x00f 3 1700000000.5 b.txt\x00garbage\x00" +
		"l 0 1700000000.0 link\x00d 4096 1700000000.0 sub/\x00"
	read := func(prefix string, opts storage.BrowseOptions, limit int) (storage.BrowsePage, error) {
		return browsePage(strings.NewReader(records), "data/", prefix, opts, limit)
	}
	page, err := read("data/", storage.BrowseOptions{PageSize: 2}, 100)
	if err != nil || len(page.Objects) != 1 || page.Objects[0].Path != "data/a.txt" || page.Objects[0].Size != 5 ||
		len(page.Prefixes) != 1 || page.Prefixes[0] != "data/alpha/" || page.NextPageToken != "data/alpha/" {
		t.Fatalf("first page = %+v, %v", page, err)
	}
	page, err = read("data/", storage.BrowseOptions{PageSize: 2, PageToken: page.NextPageToken}, 100)
	if err != nil || len(page.Objects) != 1 || page.Objects[0].Path != "data/b.txt" || len(page.Prefixes) != 1 ||
		page.Prefixes[0] != "data/sub/" || page.NextPageToken != "" {
		t.Fatalf("second page = %+v, %v", page, err)
	}
	page, err = read("data/a", storage.BrowseOptions{}, 100)
	if err != nil || len(page.Objects) != 1 || page.Objects[0].Path != "data/a.txt" || len(page.Prefixes) != 1 || page.Prefixes[0] != "data/alpha/" {
		t.Errorf("name-prefix page = %+v, %v", page, err)
	}
}

// One Browse call reads at most limit entries: pages within them are served, one beyond fails.
func TestBrowseReadsABoundedNumberOfEntries(t *testing.T) {
	var records strings.Builder
	for i := range 10 {
		fmt.Fprintf(&records, "f 1 1700000000.0 f%02d\x00", i)
	}
	page, err := browsePage(strings.NewReader(records.String()), "", "", storage.BrowseOptions{PageSize: 3}, 4)
	if err != nil || len(page.Objects) != 3 || page.NextPageToken != "f02" {
		t.Fatalf("first page within the bound = %+v, %v", page, err)
	}
	if _, err := browsePage(strings.NewReader(records.String()), "", "", storage.BrowseOptions{PageSize: 3, PageToken: "f02"}, 4); !errors.Is(err, storage.ErrUnsupported) {
		t.Errorf("page beyond the bound = %v, want ErrUnsupported", err)
	}
}

// Listings leave out a write's leftover part file, but not a name merely containing the marker.
func TestListingsLeaveOutPartFiles(t *testing.T) {
	var listed []string
	records := "1 1700000000.0 a.txt\x001 1700000000.0 a.txt.airavata-part-0011aabb\x00" +
		"1 1700000000.0 notes.airavata-part-draft\x001 1700000000.0 sub/b.airavata-part-ffffffff\x00"
	yieldListing(strings.NewReader(records), "", "", func(info storage.ObjectInfo, err error) bool {
		listed = append(listed, info.Path)
		return true
	})
	if want := []string{"a.txt", "notes.airavata-part-draft"}; !slices.Equal(listed, want) {
		t.Errorf("listed %q, want %q", listed, want)
	}
	page, err := browsePage(strings.NewReader("f 1 1700000000.0 a.txt\x00f 1 1700000000.0 a.txt.airavata-part-0011aabb\x00"+
		"d 4096 1700000000.0 b.airavata-part-0011aabb/\x00"), "", "", storage.BrowseOptions{}, 100)
	if err != nil || len(page.Objects) != 1 || page.Objects[0].Path != "a.txt" || len(page.Prefixes) != 1 {
		t.Errorf("browsed %+v, %v; want a.txt and the directory", page, err)
	}
}

// List yields each entry as it arrives instead of holding the whole tree.
func TestListYieldsAsTheStreamArrives(t *testing.T) {
	pr, pw := io.Pipe()
	got := make(chan string)
	go yieldListing(pr, "out/", "out/", func(info storage.ObjectInfo, err error) bool {
		got <- info.Path
		return true
	})
	next := func() string {
		select {
		case p := <-got:
			return p
		case <-time.After(5 * time.Second):
			t.Fatal("no entry yielded while the stream is still open")
			return ""
		}
	}
	go pw.Write([]byte("1 1700000000.0 a\x002 1700000000.0 b"))
	if p := next(); p != "out/a" {
		t.Fatalf("first entry = %q, want out/a", p)
	}
	go pw.Write([]byte("\x00"))
	if p := next(); p != "out/b" {
		t.Fatalf("second entry = %q, want out/b", p)
	}
	pw.Close()
}
