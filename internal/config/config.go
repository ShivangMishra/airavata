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

// Package config loads runtime settings, carrying over the properties the Java
// service read from application.properties.
package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/apache/airavata/internal/storage/transfer"
)

// Config is the resolved server configuration.
type Config struct {
	// HTTPAddr is the listen address, from server.port.
	HTTPAddr string

	// Database
	DSN string

	// AutoMigrate mirrors spring.jpa.hibernate.ddl-auto: on, the schema is created or
	// updated from the entity model at startup.
	AutoMigrate bool

	// CORSAllowedOrigins is airavata.cors.allowed-origins.
	CORSAllowedOrigins []string

	// CILogon. Issuer is where the dashboard's sign-in discovers the authorization
	// and token endpoints; the client id and secret serve both sign-in and
	// introspection.
	Issuer           string
	IntrospectionURI string
	UserInfoURI      string
	ClientID         string
	ClientSecret     string

	// Root account
	RootAccountEnabled bool
	RootAccountToken   string

	EmailMonitorAddress     string
	EmailMonitorAppPassword string

	WorkflowBackendType       string
	WorkflowBackendSqlitePath string

	// DashboardDir is the dashboard's static export (dashboard/out after "npm run
	// build"), served under /dashboard/ alongside the API. Empty disables it.
	DashboardDir string

	// LandingDir is a directory holding the landing page signed-out visitors see
	// (index.html and whatever it links to), served under /dashboard/landing/ in place
	// of the one built into the dashboard. Empty keeps the built-in page.
	LandingDir string

	// PublicURL is where compute nodes reach this server, http(s)://host[:port]. A
	// job's Linkspan dials its ws(s) form to link back; see internal/link.
	PublicURL string

	// Transfer bounds how data moves between storages and compute work areas.
	Transfer TransferConfig
}

// TransferConfig is the AIRAVATA_TRANSFER_* and AIRAVATA_RELAY_* settings.
type TransferConfig struct {
	// Strategies is the comma-separated list of allowed strategies; empty allows all.
	Strategies      string
	Readback        bool
	RequireChecksum bool

	// RelayMaxBytes caps one relay task; 0 is unlimited.
	RelayMaxBytes          int64
	RelayMaxTransfers      int
	RelayMaxStreams        int
	RelayMaxBytesPerSecond int64
	RelaySpoolDir          string
	RelaySpoolMaxBytes     int64
	// S3WriteBufferBytes bounds the memory a worker's S3 writes buffer at once.
	S3WriteBufferBytes int64
	// S3 multipart settings, named after the AWS CLI's multipart_threshold, multipart_chunksize and max_concurrent_requests.
	S3MultipartThresholdBytes int64
	S3PartBytes               int64
	S3PartConcurrency         int
	// UploadMaxBytes caps one upload through the server; 0 is unlimited.
	UploadMaxBytes int64
}

// Load reads configuration from the environment, applying the same defaults the Java
// application.properties declared.
func load() (Config, error) {
	cfg := Config{
		HTTPAddr:    ":" + env("SERVER_PORT", "9095"),
		DSN:         env("AIRAVATA_DB_DSN", defaultDSN()),
		AutoMigrate: envBool("AIRAVATA_DB_AUTO_MIGRATE", true),

		CORSAllowedOrigins: strings.Split(env("AIRAVATA_CORS_ALLOWED_ORIGINS", "*"), ","),

		Issuer:           env("CILOGON_ISSUER", "https://cilogon.org"),
		IntrospectionURI: env("CILOGON_INTROSPECTION_URI", "https://cilogon.org/oauth2/introspect"),
		UserInfoURI:      env("CILOGON_USERINFO_URI", "https://cilogon.org/oauth2/userinfo"),
		ClientID:         env("CILOGON_CLIENT_ID", ""),
		ClientSecret:     env("CILOGON_CLIENT_SECRET", ""),

		RootAccountEnabled:        envBool("AIRAVATA_ROOT_ACCOUNT_ENABLED", true),
		RootAccountToken:          env("AIRAVATA_ROOT_ACCOUNT_TOKEN", ""),
		EmailMonitorAddress:       env("AIRAVATA_EMAIL_MONITOR_ADDRESS", ""),
		EmailMonitorAppPassword:   env("AIRAVATA_EMAIL_MONITOR_APP_PASSWORD", ""),
		WorkflowBackendType:       env("AIRAVATA_WORKFLOW_BACKEND_TYPE", "sqlite"),
		WorkflowBackendSqlitePath: env("AIRAVATA_WORKFLOW_BACKEND_SQLITE_PATH", "/tmp/airavataorchestrator.sqlite"),
		DashboardDir:              dashboardDir(),
		LandingDir:                env("AIRAVATA_LANDING_DIR", ""),
		PublicURL:                 env("AIRAVATA_PUBLIC_URL", "http://localhost:"+env("SERVER_PORT", "9095")),
	}

	var err error
	cfg.Transfer, err = loadTransfer()
	if err != nil {
		return Config{}, err
	}

	// Without a root account and without CILogon credentials there is no way to
	// authenticate at all, which would leave every guarded endpoint permanently
	// unreachable. Fail at startup rather than at the first request.
	if !cfg.RootAccountEnabled && cfg.ClientID == "" {
		return Config{}, fmt.Errorf(
			"no authentication configured: enable the root account or set CILOGON_CLIENT_ID")
	}

	return cfg, nil
}

func FetchSystemConfigs() (Config, error) {
	// Make this singleton to only load the configuration once.
	var (
		once sync.Once
		cfg  Config
		err  error
	)
	once.Do(func() {
		cfg, err = load()
	})

	return cfg, err
}

// defaultDSN builds the PostgreSQL connection URL from the same host, port, database,
// user and password defaults the Java service used.
//
// sslmode is disabled because the default host is localhost — a development database
// reached over a loopback socket. A deployment talking to a real server should set
// AIRAVATA_DB_SSLMODE to require (or stricter), or supply AIRAVATA_DB_DSN outright.
func defaultDSN() string {
	return fmt.Sprintf("postgres://%s@%s:%s/%s?sslmode=%s",
		url.UserPassword(env("AIRAVATA_DB_USER", "airavata"), env("AIRAVATA_DB_PASSWORD", "123456")).String(),
		env("AIRAVATA_DB_HOST", "localhost"),
		env("AIRAVATA_DB_PORT", "15432"),
		env("AIRAVATA_DB_NAME", "airavata"),
		env("AIRAVATA_DB_SSLMODE", "disable"),
	)
}

// dashboardDir is AIRAVATA_DASHBOARD_DIR, defaulting to dashboard/out relative to the
// working directory — where the build leaves it when the server is run from the
// repository root. AIRAVATA_DASHBOARD_ENABLED=false turns it off.
func dashboardDir() string {
	if !envBool("AIRAVATA_DASHBOARD_ENABLED", true) {
		return ""
	}
	return env("AIRAVATA_DASHBOARD_DIR", "dashboard/out")
}

func loadTransfer() (TransferConfig, error) {
	t := TransferConfig{
		Strategies:      env("AIRAVATA_TRANSFER_STRATEGIES", ""),
		Readback:        envBool("AIRAVATA_TRANSFER_READBACK", false),
		RequireChecksum: envBool("AIRAVATA_TRANSFER_REQUIRE_CHECKSUM", false),
		RelaySpoolDir:   env("AIRAVATA_RELAY_SPOOL_DIR", os.TempDir()),
	}
	ints := []struct {
		key      string
		fallback int64
		dst      *int64
	}{
		{"AIRAVATA_RELAY_MAX_BYTES", 0, &t.RelayMaxBytes},
		{"AIRAVATA_RELAY_MAX_BYTES_PER_SECOND", 0, &t.RelayMaxBytesPerSecond},
		{"AIRAVATA_RELAY_SPOOL_MAX_BYTES", 5 << 30, &t.RelaySpoolMaxBytes},
		{"AIRAVATA_UPLOAD_MAX_BYTES", 5 << 30, &t.UploadMaxBytes},
		{"AIRAVATA_S3_WRITE_BUFFER_BYTES", 512 << 20, &t.S3WriteBufferBytes},
		{"AIRAVATA_S3_MULTIPART_THRESHOLD_BYTES", 64 << 20, &t.S3MultipartThresholdBytes},
		{"AIRAVATA_S3_PART_BYTES", 8 << 20, &t.S3PartBytes},
	}
	for _, i := range ints {
		v, err := envInt64(i.key, i.fallback)
		if err != nil {
			return TransferConfig{}, err
		}
		*i.dst = v
	}
	if err := checkS3(&t); err != nil {
		return TransferConfig{}, err
	}
	if _, err := transfer.ParsePolicy(t.Strategies); err != nil {
		return TransferConfig{}, fmt.Errorf("AIRAVATA_TRANSFER_STRATEGIES: %w", err)
	}
	transfers, err := envInt64("AIRAVATA_RELAY_MAX_TRANSFERS", 8)
	if err != nil {
		return TransferConfig{}, err
	}
	streams, err := envInt64("AIRAVATA_RELAY_MAX_STREAMS", 32)
	if err != nil {
		return TransferConfig{}, err
	}
	if transfers < 1 || streams < 1 {
		return TransferConfig{}, fmt.Errorf("AIRAVATA_RELAY_MAX_TRANSFERS and AIRAVATA_RELAY_MAX_STREAMS must be at least 1")
	}
	t.RelayMaxTransfers, t.RelayMaxStreams = int(transfers), int(streams)
	return t, nil
}

// checkS3 holds the S3 settings to S3's limits, and the write buffer to what one stream may hold.
func checkS3(t *TransferConfig) error {
	const minPart, maxPart = 5 << 20, 5 << 30
	if t.S3PartBytes < minPart || t.S3PartBytes > maxPart {
		return fmt.Errorf("AIRAVATA_S3_PART_BYTES must be between 5242880 (5 MiB) and 5368709120 (5 GiB), S3's part limits")
	}
	if t.S3MultipartThresholdBytes < minPart || t.S3MultipartThresholdBytes > maxPart {
		return fmt.Errorf("AIRAVATA_S3_MULTIPART_THRESHOLD_BYTES must be between 5242880 (5 MiB) and 5368709120 (5 GiB), S3's largest single upload")
	}
	concurrency, err := envInt64("AIRAVATA_S3_PART_CONCURRENCY", 5)
	if err != nil {
		return err
	}
	if concurrency < 1 || concurrency > 64 {
		return fmt.Errorf("AIRAVATA_S3_PART_CONCURRENCY must be between 1 and 64")
	}
	t.S3PartConcurrency = int(concurrency)
	// A stream below the threshold holds all its parts until it ends, so they must fit in the buffer.
	if t.S3WriteBufferBytes < t.S3MultipartThresholdBytes+t.S3PartBytes {
		return fmt.Errorf("AIRAVATA_S3_WRITE_BUFFER_BYTES must be at least AIRAVATA_S3_MULTIPART_THRESHOLD_BYTES plus AIRAVATA_S3_PART_BYTES")
	}
	return nil
}

// envInt64 reads a non-negative integer, failing on a malformed value rather than
// silently falling back: a typo in a limit should not lift it.
func envInt64(key string, fallback int64) (int64, error) {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback, nil
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer, got %q", key, v)
	}
	return n, nil
}

func env(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

func envBool(key string, fallback bool) bool {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return parsed
}
