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

// Package sshfs is the storage driver for hosts reached over SSH. SCP moves file
// contents with the scp protocol, exactly as before the storage SPI; metadata, listing,
// renames and hashing run as quoted shell commands on the host.
package sshfs

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	credmodel "github.com/apache/airavata/api/credentials/model"
	"github.com/apache/airavata/internal/ssh"
	"github.com/apache/airavata/internal/storage"
)

// Config is an SSH-family storage's non-secret settings.
type Config struct {
	Host      string `json:"host"`
	Port      int    `json:"port,omitempty"`
	LoginUser string `json:"loginUser"`
	// RootPath, when set, confines every path to it; paths are then relative.
	RootPath string `json:"rootPath,omitempty"`
}

// Driver opens SSH-family stores over one shared connection pool.
type Driver struct {
	kind storage.Kind
	ssh  *ssh.GlobalSSHContext
}

// SCP returns the SCP driver.
func SCP(sshContext *ssh.GlobalSSHContext) *Driver {
	return &Driver{kind: storage.KindSCP, ssh: sshContext}
}

func (d *Driver) Kind() storage.Kind                { return d.kind }
func (d *Driver) CredentialKinds() []credmodel.Kind { return nil }
func (d *Driver) PathRules() storage.PathRules {
	return storage.PathRules{AllowAbsolute: true, MaxLen: 4096, CollapseSegments: true}
}

func (d *Driver) URI(cfg storage.Config, p string) string {
	c, _ := cfg.(Config)
	host := c.Host
	if c.Port != 0 && c.Port != 22 {
		host += ":" + strconv.Itoa(c.Port)
	}
	full := p
	if c.RootPath != "" {
		full = path.Join(c.RootPath, p)
	}
	if !strings.HasPrefix(full, "/") {
		full = "/~/" + full
	}
	return "scp://" + c.LoginUser + "@" + host + full
}

// ConfigSchema describes Config.
func (d *Driver) ConfigSchema() json.RawMessage { return configSchema }

var configSchema = json.RawMessage(`{
  "type": "object",
  "additionalProperties": false,
  "required": ["host", "loginUser"],
  "properties": {
    "host": {"type": "string", "minLength": 1},
    "port": {"type": "integer", "minimum": 1, "maximum": 65535, "default": 22},
    "loginUser": {"type": "string", "minLength": 1},
    "rootPath": {"type": "string", "description": "Confines every path to this directory, lexically: symbolic links under it are followed"}
  }
}`)

// ParseConfig strictly decodes and validates a Config.
func (d *Driver) ParseConfig(raw json.RawMessage) (storage.Config, error) {
	var c Config
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("invalid %s config: %v", d.kind, err)
	}
	c.Host = strings.TrimSpace(c.Host)
	c.LoginUser = strings.TrimSpace(c.LoginUser)
	if c.Host == "" || c.LoginUser == "" {
		return nil, fmt.Errorf("invalid %s config: host and loginUser are required", d.kind)
	}
	if c.Port == 0 {
		c.Port = 22
	}
	if c.Port < 1 || c.Port > 65535 {
		return nil, fmt.Errorf("invalid %s config: port %d out of range", d.kind, c.Port)
	}
	if c.RootPath != "" {
		if d.PathRules().CollapseSegments {
			c.RootPath = collapse(c.RootPath)
		}
		if _, err := storage.CleanPath(c.RootPath, d.PathRules()); err != nil {
			return nil, fmt.Errorf("invalid %s config: rootPath: %v", d.kind, err)
		}
	}
	return c, nil
}

// Open returns a store reached with the target's SSH credential.
func (d *Driver) Open(_ context.Context, t storage.Target) (storage.Store, error) {
	c, ok := t.Config.(Config)
	if !ok {
		return nil, fmt.Errorf("sshfs: config is %T, not sshfs.Config", t.Config)
	}
	var cred credmodel.SSHCredential
	switch s := t.Secret.(type) {
	case credmodel.SSHCredential:
		cred = s
	case *credmodel.SSHCredential:
		if s == nil {
			return nil, storage.Wrap(storage.ErrAuth, "open", "", errors.New("no SSH credential"))
		}
		cred = *s
	default:
		return nil, storage.Wrap(storage.ErrAuth, "open", "", fmt.Errorf("SSH storage needs an SSH credential, got %T", t.Secret))
	}
	port := c.Port
	if port == 0 {
		port = 22
	}
	return &Store{
		dial:  ssh.NewSSHDialConfig(c.Host, port, c.LoginUser, cred, t.Actor),
		ssh:   d.ssh,
		root:  c.RootPath,
		rules: d.PathRules(),
		host:  c.Host,
	}, nil
}

// Store is an SSH host reached as one login user.
type Store struct {
	dial  ssh.SSHDialConfig
	ssh   *ssh.GlobalSSHContext
	root  string
	rules storage.PathRules
	host  string
}

// CheckPath validates p as a store opened with cfg would, without opening one.
func (d *Driver) CheckPath(cfg storage.Config, p string) error {
	c, _ := cfg.(Config)
	_, err := (&Store{root: c.RootPath, rules: d.PathRules()}).remote("validate", p)
	return err
}

// remote validates p and maps it to the path on the host. Without a rootPath, ".." goes
// to the host as master's scp sent it; under one, it could climb out and is refused.
func (s *Store) remote(op, p string) (string, error) {
	rules := s.rules
	rules.AllowParentSegments = s.root == ""
	if rules.CollapseSegments {
		p = collapse(p)
	}
	if _, err := storage.CleanPath(p, rules); err != nil {
		return "", err
	}
	if s.root == "" {
		// A relative path is anchored, so one starting with "-" is never read as an option.
		if !strings.HasPrefix(p, "/") {
			return "./" + p, nil
		}
		return p, nil
	}
	if strings.HasPrefix(p, "/") {
		return "", storage.Wrap(storage.ErrInvalid, op, p, storage.Reason("absolute path on a storage with a root path"))
	}
	joined := path.Join(s.root, p)
	if strings.HasSuffix(p, "/") {
		joined += "/"
	}
	if !strings.HasPrefix(joined, "/") {
		joined = "./" + joined
	}
	return joined, nil
}

// collapse drops empty and "." segments; ".." is left for CleanPath to refuse.
func collapse(p string) string {
	if !strings.Contains(p, "//") && !strings.Contains("/"+p+"/", "/./") {
		return p
	}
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

// inCLocale runs command under sh whatever the login shell (csh, say), with errors in
// English, the only wording classify reads.
func inCLocale(command string) string {
	return "sh -c " + ssh.ShellQuote("LC_ALL=C; export LC_ALL; "+command)
}

func (s *Store) run(ctx context.Context, op, p, command string) (string, error) {
	out, _, err := ssh.RunSSHCommand(ctx, s.dial, s.ssh, inCLocale(command), "ssh "+op+" "+s.host)
	if err != nil {
		return out, s.classify(op, p, err)
	}
	return out, nil
}

// stream runs command and streams its stdout; reading to the end reports its failure.
func (s *Store) stream(ctx context.Context, op, command string) (io.ReadCloser, error) {
	return ssh.CommandReader(ctx, s.dial, s.ssh, inCLocale(command), "ssh "+op+" "+s.host)
}

// invalidErrors are the host's errors for an unusable path; a retry cannot fix them.
var invalidErrors = []string{"Not a directory", "Is a directory", "File exists", "File name too long", "Read-only file system",
	"Too many levels of symbolic links"}

// classify maps an SSH failure to a storage error class. A failed connection is
// transient; the remote's own error text decides the rest.
func (s *Store) classify(op, p string, err error) error {
	msg := err.Error()
	switch {
	case ssh.ExitStatus(err) == 127, strings.Contains(strings.ToLower(msg), "command not found"), strings.Contains(msg, ": not found"):
		return storage.Wrap(storage.ErrUnsupported, op, p, err)
	case strings.Contains(msg, "-printf") && (strings.Contains(msg, "unknown") || strings.Contains(msg, "unrecognized")):
		return storage.Wrap(storage.ErrUnsupported, op, p, fmt.Errorf("listing an SSH storage needs GNU find (-printf): %w", err))
	case strings.Contains(msg, "No such file or directory"):
		return storage.Wrap(storage.ErrNotFound, op, p, err)
	case strings.Contains(msg, "Permission denied") && strings.Contains(msg, "remote"):
		return storage.Wrap(storage.ErrPermission, op, p, err)
	case slices.ContainsFunc(invalidErrors, func(e string) bool { return strings.Contains(msg, e) }):
		return storage.Wrap(storage.ErrInvalid, op, p, err)
	case strings.Contains(msg, "unable to authenticate"), strings.Contains(msg, "could not be decrypted"):
		return storage.Wrap(storage.ErrAuth, op, p, err)
	}
	return storage.Wrap(storage.ErrTransient, op, p, err)
}

// statCommand prints "missing", "denied", "dir" or "file <size> <mtime> <mode>", following symlinks.
func statCommand(q string) string {
	return "if [ -d " + q + " ]; then echo dir; elif [ -e " + q + " ]; then s=$(stat -L -c '%s %.9Y %a' " + q +
		" 2>/dev/null || stat -L -c '%s %Y %a' " + q + " 2>/dev/null || stat -L -f '%z %Fm %Lp' " + q +
		" 2>/dev/null || stat -L -f '%z %m %Lp' " + q + ") || exit; echo \"file $s\"; " +
		"elif stat -L -- " + q + " 2>&1 >/dev/null | grep -q \"Permission denied\"; then echo denied; else echo missing; fi"
}

// parseStat reads statCommand's output for p.
func parseStat(p, out string) (storage.ObjectInfo, error) {
	fields := strings.Fields(out)
	switch {
	case len(fields) == 1 && fields[0] == "missing":
		return storage.ObjectInfo{}, storage.Wrap(storage.ErrNotFound, "stat", p, errors.New("no such file"))
	case len(fields) == 1 && fields[0] == "denied":
		return storage.ObjectInfo{}, storage.Wrap(storage.ErrPermission, "stat", p, errors.New("a parent directory is not searchable"))
	case len(fields) == 1 && fields[0] == "dir":
		return storage.ObjectInfo{}, storage.Wrap(storage.ErrInvalid, "stat", p, storage.Reason("is a directory"))
	case (len(fields) == 3 || len(fields) == 4) && fields[0] == "file":
		size, err := strconv.ParseInt(fields[1], 10, 64)
		mtime, ok := parseMtime(fields[2])
		if err != nil || !ok {
			break
		}
		var mode fs.FileMode
		if len(fields) == 4 {
			if m, err := strconv.ParseUint(fields[3], 8, 32); err == nil {
				mode = fs.FileMode(m).Perm()
			}
		}
		return storage.ObjectInfo{Path: p, Size: size, ModTime: mtime, Revision: revision(size, mtime), Mode: mode}, nil
	}
	return storage.ObjectInfo{}, storage.Wrap(storage.ErrTransient, "stat", p, fmt.Errorf("unexpected stat output %q", out))
}

// renameCommand moves a part file over final, through a symlink as scp -t did, keeping the old mode.
func renameCommand(part, final string) string {
	p := ssh.ShellQuote(part)
	return "f=" + ssh.ShellQuote(final) + "; if [ -d \"$f\" ]; then echo directory; exit 3; fi; " +
		"if [ -L \"$f\" ]; then " + resolveLink + "; fi; " +
		"if [ -f \"$f\" ]; then m=$(stat -L -c %a \"$f\" 2>/dev/null || stat -L -f %Lp \"$f\" 2>/dev/null) && chmod -- \"$m\" " + p + "; fi; " +
		"mv -f -- " + p + " \"$f\""
}

// resolveLink sets f to the end of its symlink chain: readlink -f, else one readlink per link.
const resolveLink = `t=$(readlink -f -- "$f" 2>/dev/null) && [ -n "$t" ] || { t=$f; n=0; while [ -L "$t" ]; do ` +
	`[ $n -lt 40 ] || { echo "$f: Too many levels of symbolic links" >&2; exit 1; }; ` +
	`l=$(readlink -- "$t") || exit 1; case $l in /*) t=$l ;; *) t=${t%/*}/$l ;; esac; n=$((n+1)); done; }; f=$t`

// DirExists reports whether p is a directory on the host.
func (s *Store) DirExists(ctx context.Context, p string) (bool, error) {
	rp, err := s.remote("stat", p)
	if err != nil {
		return false, err
	}
	out, err := s.run(ctx, "stat", p, statCommand(ssh.ShellQuote(rp)))
	if err != nil {
		return false, err
	}
	switch out = strings.TrimSpace(out); out {
	case "dir":
		return true, nil
	case "denied":
		_, err := parseStat(p, out)
		return false, err
	}
	return false, nil
}

// revision is "<size>-<seconds>", with ".<nanoseconds>" when the host reports a fraction.
func revision(size int64, mtime time.Time) string {
	if mtime.Nanosecond() == 0 {
		return fmt.Sprintf("%d-%d", size, mtime.Unix())
	}
	return fmt.Sprintf("%d-%d.%09d", size, mtime.Unix(), mtime.Nanosecond())
}

// parseMtime reads epoch seconds with an optional fraction (%.9Y, %Fm, find's %T@).
func parseMtime(s string) (time.Time, bool) {
	secStr, frac, _ := strings.Cut(s, ".")
	sec, err := strconv.ParseInt(secStr, 10, 64)
	if err != nil || strings.Trim(frac, "0123456789") != "" {
		return time.Time{}, false
	}
	frac = (frac + "000000000")[:9]
	nsec, _ := strconv.ParseInt(frac, 10, 64)
	return time.Unix(sec, nsec), true
}

func (s *Store) Stat(ctx context.Context, p string) (storage.ObjectInfo, error) {
	rp, err := s.remote("stat", p)
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	out, err := s.run(ctx, "stat", p, statCommand(ssh.ShellQuote(rp)))
	if err != nil {
		return storage.ObjectInfo{}, err
	}
	return parseStat(p, out)
}

// List streams find(1)'s listing of prefix's directory, sorted on the host; it needs GNU find.
func (s *Store) List(ctx context.Context, prefix string, _ storage.ListOptions) iter.Seq2[storage.ObjectInfo, error] {
	return func(yield func(storage.ObjectInfo, error) bool) {
		dir, q, err := s.listDir(prefix)
		if err != nil {
			yield(storage.ObjectInfo{}, err)
			return
		}
		r, err := s.stream(ctx, "list", listCommand(q))
		if err != nil {
			yield(storage.ObjectInfo{}, s.classify("list", prefix, err))
			return
		}
		defer r.Close()
		if err := yieldListing(r, dir, prefix, yield); err != nil {
			yield(storage.ObjectInfo{}, s.classify("list", prefix, err))
		}
	}
}

// listCommand prints "<size> <mtime> <path>" for every file under q, in byte order of path.
func listCommand(q string) string {
	return "if [ -d " + q + " ]; then " + sortedFind(q, "-type f -printf '%s %T@ %P\\0'", 3) + "; fi"
}

// sortedFind runs find -L on q sorted on the host by field key; find's errors fail it, its loops do not.
func sortedFind(q, args string, key int) string {
	return "exec 3>&1; { { find -L " + q + " " + args + " 2>&4; echo \"find exit $?\" >&4; } | " +
		"LC_ALL=C sort -z -t ' ' -k " + strconv.Itoa(key) + " >&3; echo \"sort exit $?\" >&4; } 4>&1 | awk '" + findStatus + "'"
}

// findStatus passes find's errors to stderr, drops the loops it skips, and exits with the verdict.
const findStatus = `/^find exit / { f = $3; next }; /^sort exit / { s = $3; next }; ` +
	`/File system loop detected|Filesystem loop detected|Too many levels of symbolic links/ { l = 1; next }; ` +
	`{ print > "/dev/stderr"; o = 1 }; END { exit (s != "0" || f == "" || (f != "0" && (o || l == 0))) }`

// yieldListing yields r's records under prefix as they arrive and returns the stream's error.
func yieldListing(r io.Reader, dir, prefix string, yield func(storage.ObjectInfo, error) bool) error {
	br := bufio.NewReader(r)
	for {
		rec, err := br.ReadString(0)
		if rec, ok := strings.CutSuffix(rec, "\x00"); ok {
			info, ok := parseFindRecord(rec, dir)
			if ok && strings.HasPrefix(info.Path, prefix) && !isPartFile(info.Path) && !yield(info, nil) {
				return nil
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// listDir returns the directory part of prefix and the quoted remote directory it names.
func (s *Store) listDir(prefix string) (dir, quoted string, err error) {
	dir = prefix
	if !strings.HasSuffix(dir, "/") {
		dir = path.Dir(dir) + "/"
		if dir == "./" {
			dir = ""
		}
	}
	remoteDir := s.root
	if dir != "" {
		if remoteDir, err = s.remote("list", dir); err != nil {
			return "", "", err
		}
	}
	if remoteDir == "" {
		remoteDir = "."
	} else if !strings.HasPrefix(remoteDir, "/") && !strings.HasPrefix(remoteDir, "./") {
		remoteDir = "./" + remoteDir
	}
	return dir, ssh.ShellQuote(strings.TrimSuffix(remoteDir, "/") + "/"), nil
}

// maxBrowseEntries bounds how many entries of one directory a Browse call reads.
const maxBrowseEntries = 100_000

// Browse lists one directory level with find(1), sorted on the host, reading only up to its page.
func (s *Store) Browse(ctx context.Context, prefix string, opts storage.BrowseOptions) (storage.BrowsePage, error) {
	dir, q, err := s.listDir(prefix)
	if err != nil {
		return storage.BrowsePage{}, err
	}
	r, err := s.stream(ctx, "browse", browseCommand(q, dir == ""))
	if err != nil {
		return storage.BrowsePage{}, s.classify("browse", prefix, err)
	}
	defer r.Close()
	page, err := browsePage(r, dir, prefix, opts, maxBrowseEntries)
	if err != nil {
		return storage.BrowsePage{}, s.classify("browse", prefix, err)
	}
	return page, nil
}

// browseCommand lists q's entries in byte order; a missing root fails, a missing subdirectory is empty.
func browseCommand(q string, root bool) string {
	missing := ""
	if root {
		missing = " else stat -L -- " + q + " >/dev/null; exit 1;"
	}
	return "if [ -d " + q + " ]; then " + sortedFind(q, "-mindepth 1 -maxdepth 1 \\( -type d -printf 'd %s %T@ %P/\\0' -o -type f -printf 'f %s %T@ %P\\0' \\)", 4) + ";" + missing + " fi"
}

// browsePage reads one page of byte-ordered records, failing past the first limit entries.
func browsePage(r io.Reader, dir, prefix string, opts storage.BrowseOptions, limit int) (storage.BrowsePage, error) {
	size := opts.PageSize
	if size <= 0 {
		size = 1000
	}
	var page storage.BrowsePage
	br := bufio.NewReader(r)
	for n := 0; ; {
		rec, err := br.ReadString(0)
		if rec, ok := strings.CutSuffix(rec, "\x00"); ok {
			if n++; n > limit {
				return storage.BrowsePage{}, storage.Wrap(storage.ErrUnsupported, "browse", prefix,
					fmt.Errorf("the directory holds more than %d entries", limit))
			}
			typ, rest, _ := strings.Cut(rec, " ")
			info, ok := parseFindRecord(rest, dir)
			if ok && (typ == "d" || typ == "f" && !isPartFile(info.Path)) && strings.HasPrefix(info.Path, prefix) && info.Path > opts.PageToken {
				if len(page.Objects)+len(page.Prefixes) == size {
					page.NextPageToken = last(page)
					return page, nil
				}
				if typ == "d" {
					page.Prefixes = append(page.Prefixes, info.Path)
				} else {
					page.Objects = append(page.Objects, info)
				}
			}
		}
		if errors.Is(err, io.EOF) {
			return page, nil
		}
		if err != nil {
			return storage.BrowsePage{}, err
		}
	}
}

func last(p storage.BrowsePage) string {
	out := ""
	if n := len(p.Objects); n > 0 {
		out = p.Objects[n-1].Path
	}
	if n := len(p.Prefixes); n > 0 && p.Prefixes[n-1] > out {
		out = p.Prefixes[n-1]
	}
	return out
}

// parseFindRecord reads one "<size> <mtime.frac> <relative path>" record.
func parseFindRecord(rec, dir string) (storage.ObjectInfo, bool) {
	sizeStr, rest, ok := strings.Cut(rec, " ")
	if !ok {
		return storage.ObjectInfo{}, false
	}
	mtimeStr, rel, ok := strings.Cut(rest, " ")
	if !ok || rel == "" {
		return storage.ObjectInfo{}, false
	}
	size, err := strconv.ParseInt(sizeStr, 10, 64)
	if err != nil {
		return storage.ObjectInfo{}, false
	}
	mtime, ok := parseMtime(mtimeStr)
	if !ok {
		return storage.ObjectInfo{}, false
	}
	return storage.ObjectInfo{Path: dir + rel, Size: size, ModTime: mtime, Revision: revision(size, mtime)}, true
}

func (s *Store) NewReader(ctx context.Context, p string, opts storage.ReadOptions) (io.ReadCloser, storage.ObjectInfo, error) {
	info, err := s.Stat(ctx, p)
	if err != nil {
		return nil, storage.ObjectInfo{}, err
	}
	rp, _ := s.remote("read", p)
	if opts.Offset < 0 || opts.Length < 0 || opts.Offset > info.Size {
		return nil, storage.ObjectInfo{}, storage.Wrap(storage.ErrInvalid, "read", p, storage.Reason("range out of bounds"))
	}
	if opts.Offset == 0 && opts.Length == 0 {
		r, _, err := ssh.SCPReader(ctx, s.dial, s.ssh, rp)
		if err != nil {
			return nil, storage.ObjectInfo{}, s.classify("read", p, err)
		}
		return r, info, nil
	}
	want := info.Size - opts.Offset
	if opts.Length > 0 && opts.Length < want {
		want = opts.Length
	}
	if want == 0 {
		return io.NopCloser(strings.NewReader("")), info, nil
	}
	r, err := s.stream(ctx, "read range", rangeCommand(ssh.ShellQuote(rp), opts.Offset, opts.Length))
	if err != nil {
		return nil, storage.ObjectInfo{}, s.classify("read", p, err)
	}
	return &rangeReader{ReadCloser: r, store: s, path: p, left: want}, info, nil
}

// rangeCommand prints q from offset; an unreadable file fails with tail's error, as head exits 0.
func rangeCommand(q string, offset, length int64) string {
	cmd := "tail -c +" + strconv.FormatInt(offset+1, 10) + " -- " + q
	if length > 0 {
		cmd += " | head -c " + strconv.FormatInt(length, 10)
	}
	return "if [ -r " + q + " ]; then " + cmd + "; else tail -c 1 -- " + q + " >/dev/null; exit 1; fi"
}

// rangeReader yields exactly left bytes, and fails a stream that ends before them.
type rangeReader struct {
	io.ReadCloser
	store *Store
	path  string
	left  int64
}

func (r *rangeReader) Read(b []byte) (int, error) {
	if r.left <= 0 {
		return 0, io.EOF
	}
	if int64(len(b)) > r.left {
		b = b[:r.left]
	}
	n, err := r.ReadCloser.Read(b)
	r.left -= int64(n)
	switch {
	case errors.Is(err, io.EOF) && r.left > 0:
		return n, storage.Wrap(storage.ErrTransient, "read", r.path, fmt.Errorf("the range ended %d bytes short", r.left))
	case err != nil && !errors.Is(err, io.EOF):
		return n, r.store.classify("read", r.path, err)
	}
	return n, err
}

// NewWriter streams to a sibling part file and renames it into place on Commit, so a
// failed or aborted write never leaves a truncated file under the final name. SCP
// announces the size first, so it must be known.
func (s *Store) NewWriter(ctx context.Context, p string, opts storage.WriteOptions) (storage.Writer, error) {
	rp, err := s.remote("write", p)
	if err != nil {
		return nil, err
	}
	if strings.HasSuffix(p, "/") {
		return nil, storage.Wrap(storage.ErrInvalid, "write", p, storage.Reason("cannot write a directory"))
	}
	if opts.Size < 0 {
		return nil, storage.Wrap(storage.ErrUnsupported, "write", p, errors.New("scp needs the size before the bytes"))
	}
	if dir := path.Dir(rp); dir != "." && dir != "/" {
		if _, err := s.run(ctx, "mkdir", p, "mkdir -p -- "+ssh.ShellQuote(dir)); err != nil {
			return nil, err
		}
	}
	var suffix [4]byte
	rand.Read(suffix[:])
	part := rp + partMarker + hex.EncodeToString(suffix[:])

	mode := opts.Mode.Perm()
	if mode == 0 {
		mode = 0o600
	}
	wctx, cancel := context.WithCancel(ctx)
	pr, pw := io.Pipe()
	w := &writer{store: s, ctx: ctx, cancel: cancel, path: p, final: rp, part: part, pw: pw, errc: make(chan error, 1)}
	go func() {
		err := ssh.SCPWrite(wctx, s.dial, s.ssh, part, pr, opts.Size, mode)
		pr.CloseWithError(errWriterDone(err))
		w.errc <- err
	}()
	return w, nil
}

// partMarker names a write's temporary file: "<name>.airavata-part-<8 hex digits>".
const partMarker = ".airavata-part-"

// isPartFile reports a write's temporary file, which listings leave out.
func isPartFile(p string) bool {
	i := strings.LastIndex(p, partMarker)
	if i < 0 {
		return false
	}
	suffix := p[i+len(partMarker):]
	return len(suffix) == 8 && strings.Trim(suffix, "0123456789abcdef") == ""
}

func errWriterDone(err error) error {
	if err != nil {
		return err
	}
	return errors.New("sshfs: write after the transfer ended")
}

type writer struct {
	store  *Store
	ctx    context.Context
	cancel context.CancelFunc
	path   string
	final  string
	part   string
	pw     *io.PipeWriter
	errc   chan error
	done   bool
}

func (w *writer) Write(b []byte) (int, error) {
	if w.done {
		return 0, errors.New("sshfs: write after commit or abort")
	}
	if len(b) == 0 {
		return 0, nil
	}
	n, err := w.pw.Write(b)
	if err != nil {
		return n, w.store.classify("write", w.path, err)
	}
	return n, nil
}

func (w *writer) Commit() (storage.ObjectInfo, error) {
	if w.done {
		return storage.ObjectInfo{}, errors.New("sshfs: commit after commit or abort")
	}
	w.done = true
	defer w.cancel()
	w.pw.Close()
	if err := <-w.errc; err != nil {
		w.removePart()
		return storage.ObjectInfo{}, w.store.classify("write", w.path, err)
	}
	out, err := w.store.run(w.ctx, "rename", w.path, renameCommand(w.part, w.final))
	if err != nil {
		w.removePart()
		if strings.TrimSpace(out) == "directory" {
			return storage.ObjectInfo{}, storage.Wrap(storage.ErrInvalid, "write", w.path, storage.Reason("a directory is in the way"))
		}
		return storage.ObjectInfo{}, err
	}
	return w.store.Stat(w.ctx, w.path)
}

func (w *writer) Abort() error {
	if w.done {
		return nil
	}
	w.done = true
	w.cancel()
	w.pw.CloseWithError(errors.New("sshfs: write aborted"))
	<-w.errc
	w.removePart()
	return nil
}

func (w *writer) removePart() {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(w.ctx), 30*time.Second)
	defer cancel()
	_, _ = w.store.run(ctx, "remove part", w.path, "rm -f -- "+ssh.ShellQuote(w.part))
}

func (s *Store) Delete(ctx context.Context, p string) error {
	rp, err := s.remote("delete", p)
	if err != nil {
		return err
	}
	_, err = s.run(ctx, "delete", p, "rm -f -- "+ssh.ShellQuote(rp))
	return err
}

// Hash computes a checksum on the host, so a transfer can be verified without reading the bytes back.
func (s *Store) Hash(ctx context.Context, p string, algo storage.Algo) (string, error) {
	if algo != storage.SHA256 {
		return "", storage.Wrap(storage.ErrUnsupported, "hash", p, fmt.Errorf("algorithm %s", algo))
	}
	rp, err := s.remote("hash", p)
	if err != nil {
		return "", err
	}
	out, err := s.run(ctx, "hash", p, hashCommand(ssh.ShellQuote(rp)))
	if err != nil {
		return "", err
	}
	return parseHash(p, out)
}

// hashCommand prints a regular file's SHA-256, and what statCommand prints for anything else.
func hashCommand(q string) string {
	// Read from stdin: for a name with a backslash, both tools prefix their output with one.
	return "if [ -f " + q + " ]; then s=$(sha256sum < " + q + " 2>/dev/null || shasum -a 256 < " + q + ") || exit; " +
		"printf '%.64s\\n' \"$s\"; else " + statCommand(q) + "; fi"
}

func parseHash(p, out string) (string, error) {
	sum := strings.TrimSpace(out)
	switch {
	case len(sum) == 64 && strings.Trim(sum, "0123456789abcdef") == "":
		return sum, nil
	case sum == "missing":
		return "", storage.Wrap(storage.ErrNotFound, "hash", p, errors.New("no such file"))
	case sum == "denied":
		return "", storage.Wrap(storage.ErrPermission, "hash", p, errors.New("a parent directory is not searchable"))
	case sum == "dir":
		return "", storage.Wrap(storage.ErrInvalid, "hash", p, storage.Reason("is a directory"))
	case strings.HasPrefix(sum, "file"):
		return "", storage.Wrap(storage.ErrInvalid, "hash", p, storage.Reason("not a regular file"))
	}
	return "", storage.Wrap(storage.ErrTransient, "hash", p, fmt.Errorf("unexpected hash output %q", out))
}

func (s *Store) Close() error { return nil }
