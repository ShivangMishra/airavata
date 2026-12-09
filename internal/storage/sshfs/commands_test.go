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
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"github.com/apache/airavata/internal/ssh"
	"github.com/apache/airavata/internal/storage"
)

// The remote commands run here under the local sh and stat (BSD on macOS, GNU on Linux).
func runLocal(t *testing.T, command string) string {
	t.Helper()
	out, err := exec.Command("sh", "-c", command).CombinedOutput()
	if err != nil {
		t.Fatalf("%s: %v: %s", command, err, out)
	}
	return string(out)
}

// runRemote runs command as the driver does, failing as ssh.RunSSHCommand does; env adds variables.
func runRemote(command string, env ...string) (string, error) {
	cmd := exec.Command("/bin/sh", "-c", inCLocale(command))
	cmd.Env = append(os.Environ(), env...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return stdout.String(), fmt.Errorf("ssh test localhost: %w (remote: %s)", err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

// The local stat (GNU %.9Y or BSD %Fm) reports the mtime to the nanosecond.
func TestStatReportsTheMtimeToTheNanosecond(t *testing.T) {
	p := filepath.Join(t.TempDir(), "x")
	if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	mtime := time.Unix(1700000000, 123456789)
	if err := os.Chtimes(p, mtime, mtime); err != nil {
		t.Fatal(err)
	}
	info, err := parseStat("x", runLocal(t, statCommand(ssh.ShellQuote(p))))
	if err != nil || !info.ModTime.Equal(mtime) || info.Revision != "1-1700000000.123456789" {
		t.Fatalf("stat = %+v, %v; want mtime %v", info, err, mtime)
	}
}

func TestStatReportsTheFileMode(t *testing.T) {
	p := filepath.Join(t.TempDir(), "run.sh")
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(p, 0o755); err != nil {
		t.Fatal(err)
	}
	info, err := parseStat("run.sh", runLocal(t, statCommand(ssh.ShellQuote(p))))
	if err != nil || info.Mode != 0o755 || info.Size != 10 {
		t.Fatalf("stat = %+v, %v; want mode 0755, size 10", info, err)
	}
}

// A file written over another keeps the replaced file's mode; a new one keeps the part's.
func TestRenameKeepsTheReplacedFilesMode(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, mode fs.FileMode) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, mode); err != nil {
			t.Fatal(err)
		}
		return p
	}
	modeOf := func(p string) fs.FileMode {
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		return fi.Mode().Perm()
	}

	existing := write("shared.csv", 0o644)
	runLocal(t, renameCommand(write("part-1", 0o600), existing))
	if got := modeOf(existing); got != 0o644 {
		t.Errorf("overwritten file mode = %o, want 0644 kept", got)
	}
	if data, _ := os.ReadFile(existing); string(data) != "part-1" {
		t.Errorf("overwritten file holds %q, want the new bytes", data)
	}

	fresh := filepath.Join(dir, "new.sh")
	runLocal(t, renameCommand(write("part-2", 0o750), fresh))
	if got := modeOf(fresh); got != 0o750 {
		t.Errorf("new file mode = %o, want the part's 0750", got)
	}
}

// A write onto a symlink goes through it to its target, as scp -t did, with or without readlink -f.
func TestRenameWritesThroughASymlink(t *testing.T) {
	for _, noReadlinkF := range []bool{false, true} {
		dir := t.TempDir()
		for _, d := range []string{"runs", "shared"} {
			if err := os.Mkdir(filepath.Join(dir, d), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		write := func(p, body string, mode fs.FileMode) string {
			p = filepath.Join(dir, p)
			if err := os.WriteFile(p, []byte(body), mode); err != nil {
				t.Fatal(err)
			}
			return p
		}
		link := func(target, name string) string {
			p := filepath.Join(dir, name)
			if err := os.Symlink(target, p); err != nil {
				t.Fatal(err)
			}
			return p
		}
		target := write("shared/result.csv", "old", 0o644)
		link("../shared/result.csv", "runs/hop")
		final := link("hop", "runs/result.csv")
		dangling := link("../shared/new.csv", "runs/new.csv")
		loop := link("loop.csv", "runs/loop.csv")
		prefix := ""
		if noReadlinkF {
			prefix = `readlink() { if [ "$1" = -f ]; then return 1; fi; command readlink "$@"; }; `
		}
		rename := func(part, final string) error {
			_, err := runRemote(prefix + renameCommand(part, final))
			return err
		}

		if err := rename(write("runs/part-1", "new", 0o600), final); err != nil {
			t.Fatalf("rename onto a link chain (no readlink -f: %v): %v", noReadlinkF, err)
		}
		if fi, err := os.Lstat(final); err != nil || fi.Mode()&fs.ModeSymlink == 0 {
			t.Errorf("the link was replaced (no readlink -f: %v): %v", noReadlinkF, err)
		}
		if data, _ := os.ReadFile(target); string(data) != "new" {
			t.Errorf("target holds %q, want new (no readlink -f: %v)", data, noReadlinkF)
		}
		if fi, _ := os.Stat(target); fi.Mode().Perm() != 0o644 {
			t.Errorf("target mode = %o, want 0644 kept", fi.Mode().Perm())
		}
		if err := rename(write("runs/part-2", "fresh", 0o600), dangling); err != nil {
			t.Fatalf("rename onto a dangling link (no readlink -f: %v): %v", noReadlinkF, err)
		}
		if data, _ := os.ReadFile(filepath.Join(dir, "shared/new.csv")); string(data) != "fresh" {
			t.Errorf("a dangling link's target holds %q, want it created (no readlink -f: %v)", data, noReadlinkF)
		}
		err := rename(write("runs/part-3", "x", 0o600), loop)
		if err == nil {
			t.Fatalf("rename onto a link loop succeeded (no readlink -f: %v), want a failure", noReadlinkF)
		}
		if err = (&Store{}).classify("rename", "loop.csv", err); !errors.Is(err, storage.ErrInvalid) {
			t.Errorf("rename onto a link loop = %v, want ErrInvalid (no readlink -f: %v)", err, noReadlinkF)
		}
	}
}

// A symlinked file is reported as the file it points to, as scp reads it.
func TestStatFollowsSymlinks(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "v3.fa")
	if err := os.WriteFile(target, []byte("ACGTACGTACGTACGTACGT"), 0o644); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "current.fa")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	info, err := parseStat("current.fa", runLocal(t, statCommand(ssh.ShellQuote(link))))
	if err != nil || info.Size != 20 || info.Mode != 0o644 {
		t.Fatalf("stat of a symlink = %+v, %v; want the target's size 20 and mode 0644", info, err)
	}
}

// The host's error text decides the class; errors a retry cannot fix are not transient.
func TestClassifyReadsTheHostsError(t *testing.T) {
	s := &Store{}
	for msg, want := range map[string]error{
		"ssh stat h: exit 1 (remote: stat: cannot statx 'x': No such file or directory)":           storage.ErrNotFound,
		"ssh mkdir h: exit 1 (remote: mkdir: cannot create directory 'a/b': Permission denied)":    storage.ErrPermission,
		"ssh mkdir h: exit 1 (remote: mkdir: cannot create directory 'a.txt/b': Not a directory)":  storage.ErrInvalid,
		"scp upload h: remote scp: /data/x.airavata-part-0011aabb: Is a directory":                 storage.ErrInvalid,
		"ssh mkdir h: exit 1 (remote: mkdir: cannot create directory 'out': File exists)":          storage.ErrInvalid,
		"scp upload h: remote scp: /data/long.airavata-part-0011aabb: File name too long":          storage.ErrInvalid,
		"scp upload h: remote scp: /mnt/ro/x.airavata-part-0011aabb: Read-only file system":        storage.ErrInvalid,
		"ssh hash h: exit 127 (remote: bash: line 1: shasum: command not found)":                   storage.ErrUnsupported,
		"ssh hash h: exit 127 (remote: sh: 1: shasum: not found)":                                  storage.ErrUnsupported,
		"ssh hash h: exit 1 (remote: shasum: Command not found.)":                                  storage.ErrUnsupported,
		"scp upload h: remote scp: /scratch/x.airavata-part-0011aabb: No space left on device":     storage.ErrTransient,
		"scp upload h: remote scp: /home/u/x.airavata-part-0011aabb: Disk quota exceeded":          storage.ErrTransient,
		"ssh stat h: ssh: handshake failed: ssh: unable to authenticate, attempted methods [none]": storage.ErrAuth,
		"ssh stat h: connecting to h:22: dial tcp: connect: connection refused":                    storage.ErrTransient,
	} {
		if got := storage.Classify(s.classify("op", "p", errors.New(msg))); got != want {
			t.Errorf("classify(%q) = %v, want %v", msg, got, want)
		}
	}
}

// A write the remote scp refused mid-stream returns its class, not a bare (transient) error.
func TestWriteErrorsAreClassified(t *testing.T) {
	pr, pw := io.Pipe()
	pr.CloseWithError(errors.New("scp upload h: remote scp: /mnt/ro/x.airavata-part-0011aabb: Read-only file system"))
	w := &writer{store: &Store{}, path: "x", pw: pw}
	if _, err := w.Write([]byte("data")); !errors.Is(err, storage.ErrInvalid) {
		t.Errorf("write after the remote refused = %v, want ErrInvalid", err)
	}
}

// Hash checks the path is a regular file first, and says why when it is not.
func TestHashNamesWhatIsNotAFile(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "x")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	fifo := filepath.Join(dir, "fifo")
	if err := syscall.Mkfifo(fifo, 0o644); err != nil {
		t.Fatal(err)
	}
	hash := func(p string, env ...string) (string, error) {
		out, err := runRemote(hashCommand(ssh.ShellQuote(p)), env...)
		if err != nil {
			return "", (&Store{}).classify("hash", p, err)
		}
		return parseHash(p, out)
	}
	if sum, err := hash(file); err != nil || sum != "2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881" {
		t.Errorf("hash of a file = %q, %v", sum, err)
	}
	for p, want := range map[string]error{dir: storage.ErrInvalid, fifo: storage.ErrInvalid, filepath.Join(dir, "missing"): storage.ErrNotFound} {
		if _, err := hash(p); !errors.Is(err, want) {
			t.Errorf("hash of %s = %v, want %v", filepath.Base(p), err, want)
		}
	}
	if _, err := hash(file, "PATH=/var/empty"); !errors.Is(err, storage.ErrUnsupported) {
		t.Errorf("hash with neither sha256sum nor shasum = %v, want ErrUnsupported", err)
	}
}

// A path below an unsearchable directory is denied, not missing, or an in-place check deletes it.
func TestPathBelowAnUnsearchableDirectoryIsDenied(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root searches every directory")
	}
	sub := filepath.Join(t.TempDir(), "sub")
	if err := os.Mkdir(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub, "out.dat"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(sub, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(sub, 0o755) })
	q := ssh.ShellQuote(filepath.Join(sub, "out.dat"))
	out, err := runRemote(statCommand(q))
	if _, perr := parseStat("out.dat", out); err != nil || !errors.Is(perr, storage.ErrPermission) {
		t.Errorf("stat below an unsearchable directory = %q, %v, %v; want ErrPermission", out, err, perr)
	}
	out, err = runRemote(hashCommand(q))
	if _, herr := parseHash("out.dat", out); err != nil || !errors.Is(herr, storage.ErrPermission) {
		t.Errorf("hash below an unsearchable directory = %q, %v, %v; want ErrPermission", out, err, herr)
	}
	out, err = runRemote(statCommand(ssh.ShellQuote(filepath.Join(filepath.Dir(sub), "missing"))))
	if _, perr := parseStat("missing", out); err != nil || !errors.Is(perr, storage.ErrNotFound) {
		t.Errorf("stat of a missing file = %q, %v, %v; want ErrNotFound", out, err, perr)
	}
}

// A range of a file tail cannot open fails with tail's error; head alone would exit 0.
func TestRangeOfAnUnreadableFileFails(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads every file")
	}
	p := filepath.Join(t.TempDir(), "x")
	if err := os.WriteFile(p, []byte("0123456789"), 0); err != nil {
		t.Fatal(err)
	}
	for _, length := range []int64{4, 0} {
		out, err := runRemote(rangeCommand(ssh.ShellQuote(p), 3, length))
		if err == nil {
			t.Fatalf("range read of an unreadable file printed %q, want a failure", out)
		}
		if err = (&Store{}).classify("read", p, err); !errors.Is(err, storage.ErrPermission) {
			t.Errorf("range read of an unreadable file = %v, want ErrPermission", err)
		}
	}
	if err := os.Chmod(p, 0o644); err != nil {
		t.Fatal(err)
	}
	if out, err := runRemote(rangeCommand(ssh.ShellQuote(p), 3, 4)); err != nil || out != "3456" {
		t.Errorf("range read = %q, %v; want 3456", out, err)
	}
}

// A range that ends before its length is an error, never a short successful read.
func TestShortRangeIsAnError(t *testing.T) {
	r := &rangeReader{ReadCloser: io.NopCloser(strings.NewReader("abc")), store: &Store{}, path: "x", left: 5}
	if got, err := io.ReadAll(r); !errors.Is(err, storage.ErrTransient) || string(got) != "abc" {
		t.Errorf("short range = %q, %v; want the bytes and ErrTransient", got, err)
	}
	failed := io.NopCloser(io.MultiReader(strings.NewReader("ab"), iotest.ErrReader(errors.New("ssh read range h: exit 1 (remote: tail: x: Permission denied)"))))
	r = &rangeReader{ReadCloser: failed, store: &Store{}, path: "x", left: 5}
	if _, err := io.ReadAll(r); !errors.Is(err, storage.ErrPermission) {
		t.Errorf("range whose command failed = %v, want ErrPermission", err)
	}
	r = &rangeReader{ReadCloser: io.NopCloser(strings.NewReader("abcdef")), store: &Store{}, path: "x", left: 4}
	if got, err := io.ReadAll(r); err != nil || string(got) != "abcd" {
		t.Errorf("range = %q, %v; want exactly abcd", got, err)
	}
}

// withFind runs command with find replaced by a shell function whose body is given.
func withFind(body, command string) (string, error) {
	return runRemote("find() { " + body + "; }; " + command)
}

// The host sorts a listing in byte order, and the pipe through sort keeps find's failure.
func TestListingIsSortedOnTheHostAndKeepsFindsFailure(t *testing.T) {
	q := ssh.ShellQuote(t.TempDir() + "/")
	out, err := withFind(`printf '1 1.0 b\0'; printf '2 2.0 B\0'; printf '3 3.0 a b\0'; printf '4 4.0 a/x\0'; printf '5 5.0 a.b\0'`, listCommand(q))
	if want := "2 2.0 B\x003 3.0 a b\x005 5.0 a.b\x004 4.0 a/x\x001 1.0 b\x00"; err != nil || out != want {
		t.Errorf("listing = %q, %v; want %q", out, err, want)
	}
	out, err = withFind(`printf 'f 1 1.0 a/\0'; printf 'd 1 1.0 a.txt\0'; printf 'f 1 1.0 a-b\0'`, browseCommand(q, false))
	if want := "f 1 1.0 a-b\x00d 1 1.0 a.txt\x00f 1 1.0 a/\x00"; err != nil || out != want {
		t.Errorf("browse listing = %q, %v; want %q", out, err, want)
	}
	out, err = withFind(`printf '1 1.0 b\0'; echo "find: './locked': Permission denied" >&2; return 1`, listCommand(q))
	if err == nil {
		t.Fatalf("listing where find failed = %q, want a failure", out)
	}
	if err = (&Store{}).classify("list", "", err); !errors.Is(err, storage.ErrPermission) {
		t.Errorf("listing where find failed = %v, want ErrPermission", err)
	}
	if out, err := withFind(`printf '1 1.0 b\0'; return 137`, listCommand(q)); err == nil {
		t.Errorf("listing where find was killed = %q, want a failure", out)
	}
}

// find -L skips a symlink loop and exits 1; that alone does not fail a listing, other errors do.
func TestListingSkipsSymlinkLoopsOnly(t *testing.T) {
	q := ssh.ShellQuote(t.TempDir() + "/")
	loops := `echo "find: File system loop detected; './self' is part of the same file system loop as '.'." >&2; ` +
		`echo "find: './selfloop': Too many levels of symbolic links" >&2`
	out, err := withFind(`printf '1 1.0 a\0'; `+loops+`; return 1`, listCommand(q))
	if err != nil || out != "1 1.0 a\x00" {
		t.Errorf("listing with symlink loops = %q, %v; want the other entries and no error", out, err)
	}
	out, err = withFind(`printf '1 1.0 a\0'; `+loops+`; echo "find: './locked': Permission denied" >&2; return 1`, listCommand(q))
	if err == nil {
		t.Fatalf("listing with a loop and an unreadable directory = %q, want a failure", out)
	}
	if err = (&Store{}).classify("list", "", err); !errors.Is(err, storage.ErrPermission) {
		t.Errorf("listing with a loop and an unreadable directory = %v, want ErrPermission", err)
	}
	if out, err := withFind(`printf '1 1.0 a\0'; return 1`, listCommand(q)); err == nil {
		t.Errorf("listing where find failed silently = %q, want a failure", out)
	}
}

// List and Browse follow a symlinked directory as they would the directory itself.
func TestListingFollowsSymlinkedDirectories(t *testing.T) {
	if _, err := runRemote("find / -maxdepth 0 -printf ''"); err != nil {
		t.Skip("no GNU find here; hosts are required to have one")
	}
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "real"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "real", "a"), []byte("a"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("real", filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	q := ssh.ShellQuote(dir + "/")
	out, err := runRemote(listCommand(q))
	if err != nil || !strings.Contains(out, " link/a\x00") || !strings.Contains(out, " real/a\x00") {
		t.Errorf("listing = %q, %v; want link/a and real/a", out, err)
	}
	out, err = runRemote(browseCommand(q, true))
	linked := false
	for _, rec := range strings.Split(out, "\x00") {
		linked = linked || strings.HasPrefix(rec, "d ") && strings.HasSuffix(rec, " link/")
	}
	if err != nil || !linked {
		t.Errorf("browse = %q, %v; want link/ as a directory", out, err)
	}
}

// Browsing a missing root fails with stat's reason; a missing subdirectory is an empty page.
func TestBrowseOfAMissingRootFails(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "file"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	browse := func(p string, root bool) error {
		out, err := runRemote(browseCommand(ssh.ShellQuote(p+"/"), root))
		if err != nil {
			return (&Store{}).classify("browse", "", err)
		}
		if out != "" {
			return fmt.Errorf("listed %q", out)
		}
		return nil
	}
	missing := filepath.Join(dir, "missing")
	for p, want := range map[string]error{missing: storage.ErrNotFound, filepath.Join(dir, "file"): storage.ErrInvalid} {
		if err := browse(p, true); !errors.Is(err, want) {
			t.Errorf("browse of root %s = %v, want %v", filepath.Base(p), err, want)
		}
	}
	if err := browse(missing, false); err != nil {
		t.Errorf("browse of a missing subdirectory = %v, want an empty page", err)
	}
	if os.Geteuid() != 0 {
		locked := filepath.Join(dir, "locked")
		if err := os.MkdirAll(filepath.Join(locked, "root"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(locked, 0); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(locked, 0o755) })
		if err := browse(filepath.Join(locked, "root"), true); !errors.Is(err, storage.ErrPermission) {
			t.Errorf("browse of a root below an unsearchable directory = %v, want ErrPermission", err)
		}
	}
}

// A host whose find lacks -printf (BSD, busybox) cannot be listed: unsupported, not transient.
func TestListingWithoutGNUFindIsUnsupported(t *testing.T) {
	q := ssh.ShellQuote(t.TempDir() + "/")
	for _, msg := range []string{"find: -printf: unknown primary or operator", "find: unrecognized: -printf"} {
		out, err := withFind(`echo "`+msg+`" >&2; return 1`, listCommand(q))
		if err == nil {
			t.Fatalf("listing with %q = %q, want a failure", msg, out)
		}
		err = (&Store{}).classify("list", "", err)
		if !errors.Is(err, storage.ErrUnsupported) {
			t.Errorf("listing with %q = %v, want ErrUnsupported", msg, err)
		}
	}
}

// A stat that cannot run fails the command instead of printing a "file" line with no fields.
func TestStatThatCannotRunIsReported(t *testing.T) {
	p := filepath.Join(t.TempDir(), "x")
	if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := runRemote(statCommand(ssh.ShellQuote(p)), "PATH=/var/empty")
	if err == nil {
		t.Fatalf("stat without a stat tool printed %q, want a failure", out)
	}
	if err = (&Store{}).classify("stat", p, err); !errors.Is(err, storage.ErrUnsupported) {
		t.Errorf("stat without a stat tool = %v, want ErrUnsupported", err)
	}
}

// A driver command runs under sh in the C locale whatever the account's login shell and locale are,
// so the host's errors are in the wording classify reads; csh and tcsh take neither sh syntax nor a quoted newline.
func TestCommandsRunUnderAnyLoginShell(t *testing.T) {
	command := `if [ -d / ]; then printf 'dir %s ' "$LC_ALL"; fi; ` + statCommand(ssh.ShellQuote("/")) +
		` | awk '` + findStatus + `' 2>/dev/null; echo 'it'"'"'s'`
	ran := 0
	for _, shell := range []string{"/bin/sh", "/bin/csh", "/bin/tcsh", "/bin/bash"} {
		if _, err := os.Stat(shell); err != nil {
			continue
		}
		ran++
		cmd := exec.Command(shell, "-c", inCLocale(command))
		cmd.Env = append(os.Environ(), "LC_ALL=de_DE.UTF-8")
		out, err := cmd.CombinedOutput()
		if err != nil || !strings.HasPrefix(string(out), "dir C ") || !strings.HasSuffix(string(out), "it's\n") {
			t.Errorf("under %s: %v %q; want the sh command's own output", shell, err, out)
		}
	}
	if ran == 0 {
		t.Skip("no shell to run under")
	}
}
