package server

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/mojatter/s2"
)

// splitList splits a comma-separated list, trimming entries and dropping empty ones; "" gives nil.
func splitList(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := parts[:0]
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

const (
	EnvS2ServerConfig          = "S2_SERVER_CONFIG"
	EnvS2ServerListen          = "S2_SERVER_LISTEN"
	EnvS2ServerConsoleListen   = "S2_SERVER_CONSOLE_LISTEN"
	EnvS2ServerHealthPath      = "S2_SERVER_HEALTH_PATH"
	EnvS2ServerType            = "S2_SERVER_TYPE"
	EnvS2ServerRoot            = "S2_SERVER_ROOT"
	EnvS2ServerExtra           = "S2_SERVER_EXTRA"
	EnvS2ServerOSFS            = "S2_SERVER_OSFS"
	EnvS2ServerS3              = "S2_SERVER_S3"
	EnvS2ServerGCS             = "S2_SERVER_GCS"
	EnvS2ServerAzblob          = "S2_SERVER_AZBLOB"
	EnvS2ServerMaxUploadSize   = "S2_SERVER_MAX_UPLOAD_SIZE"
	EnvS2ServerMaxPreviewSize  = "S2_SERVER_MAX_PREVIEW_SIZE"
	EnvS2ServerMultipartMaxAge = "S2_SERVER_MULTIPART_MAX_AGE"
	EnvS2ServerUser            = "S2_SERVER_USER"
	EnvS2ServerPassword        = "S2_SERVER_PASSWORD" // #nosec G101 -- env var name, not a credential
	EnvS2ServerBuckets         = "S2_SERVER_BUCKETS"
	EnvS2ServerDomains         = "S2_SERVER_DOMAINS"
	EnvS2ServerLogLevel        = "S2_SERVER_LOG_LEVEL"
)

// Config is a configuration for the server.
type Config struct {
	s2.Config
	// Listen is the address the S3-compatible API listens on.
	Listen string `json:"listen"`
	// ConsoleListen is the address the Web Console listens on. The
	// console runs on a dedicated listener so the S3 API can own the
	// root path without any prefix. Set to an empty string to disable
	// the console entirely.
	ConsoleListen string `json:"console_listen"`
	// HealthPath is the path the health check endpoint is mounted at on
	// the S3 listener. Its first path segment is reserved and cannot be
	// used as a bucket name (Buckets.Create returns ErrReservedBucketName
	// for that name). The default "/healthz" reserves the bucket name
	// "healthz". Must start with "/" and have at least one segment after
	// it. Set to an empty string to disable the health endpoint entirely.
	HealthPath string `json:"health_path"`
	// MaxUploadSize is the maximum upload size in bytes. When 0, a backend-specific
	// default is used (see EffectiveMaxUploadSize): 5 GiB for osfs/s3, 16 MiB for
	// memfs. The conservative memfs default protects the host from accidental
	// OOM when a large upload targets the in-memory backend; set an explicit
	// value here to override.
	MaxUploadSize int64 `json:"max_upload_size"`
	// MaxPreviewSize is the maximum file size for text preview in bytes (0 or negative = default 10 MiB).
	MaxPreviewSize int64 `json:"max_preview_size"`
	// MultipartMaxAge is the upload lifetime in seconds (0 = default, negative = forever).
	MultipartMaxAge int64 `json:"multipart_max_age"`
	// User is the username for authentication (Basic Auth for Web Console, Access Key ID for S3 API).
	// When empty, authentication is disabled.
	User string `json:"user"`
	// Password is the password for authentication (Basic Auth password for Web Console, Secret Access Key for S3 API).
	Password string `json:"password"`
	// Users is a list of additional principals for multi-user auth. SigV4
	// and BasicAuth check these in addition to the legacy single User/
	// Password pair above; each entry's Policy (if set) governs what that
	// principal may do. Config-file only -- there is no environment
	// variable equivalent.
	//
	// An entry whose AccessKeyID is AnonymousAccessKeyID ("*") is the
	// anonymous principal: SigV4 falls back to it for S3 API requests that
	// carry no Authorization header and no presigned-URL query parameters,
	// instead of rejecting them outright. BasicAuth (the Web Console) never
	// consults it -- anonymous browsing of the bucket sidebar is out of
	// scope. See Config.Validate and anonymousAllowedActions for the
	// constraints placed on this entry.
	Users []User `json:"users,omitempty"`
	// Buckets is a list of bucket names to create on startup if they don't already exist.
	Buckets []string `json:"buckets"`
	// Domains are host names under which <bucket>.<domain> serves virtual-hosted-style requests; the Host port is ignored.
	Domains []string `json:"domains"`
	// LogLevel is the lowest level Run sets on slog's default logger: "debug", "info" (default), "warn" or "error".
	LogLevel slog.Level `json:"log_level"`
}

const (
	DefaultMaxUploadSize      = 5 << 30  // 5 GiB — default for osfs/s3 backends.
	DefaultMemfsMaxUploadSize = 16 << 20 // 16 MiB — conservative default for the in-memory backend.
	DefaultMaxPreviewSize     = 10 << 20 // 10 MiB
)

// DefaultMultipartMaxAge is the upload lifetime when MultipartMaxAge is 0.
const DefaultMultipartMaxAge = 24 * time.Hour

// DefaultRoot is the default storage root path used by DefaultConfig when
// the user does not supply one via -root, -f, or S2_SERVER_ROOT.
//
// It is intentionally a var (not a const) so that binaries can be built with
// a different default via linker flags, matching the same idiom used for
// version injection:
//
//	cd cmd/s2-server && go build -ldflags "-X github.com/mojatter/s2/server.DefaultRoot=/var/lib/s2" .
//
// This lets the stock "go install" binary default to a relative "data"
// directory (so a new user can run s2-server in any directory and
// immediately see where data lands) while the Docker image is built with
// /var/lib/s2 baked in.
var DefaultRoot = "data"

// EffectiveMaxUploadSize returns the upload size limit to enforce for this
// configuration. When MaxUploadSize is explicitly set (> 0) it is returned
// as-is; otherwise a backend-specific default is chosen so that switching
// Type to memfs does not silently inherit the 5 GiB default.
func (cfg *Config) EffectiveMaxUploadSize() int64 {
	if cfg.MaxUploadSize > 0 {
		return cfg.MaxUploadSize
	}
	if cfg.Type == s2.TypeMemFS {
		return DefaultMemfsMaxUploadSize
	}
	return DefaultMaxUploadSize
}

// EffectiveMaxPreviewSize returns MaxPreviewSize, or DefaultMaxPreviewSize when it is not positive.
func (cfg *Config) EffectiveMaxPreviewSize() int64 {
	if cfg.MaxPreviewSize > 0 {
		return cfg.MaxPreviewSize
	}
	return DefaultMaxPreviewSize
}

// EffectiveMultipartMaxAge returns the upload lifetime, or 0 when uploads never expire.
func (cfg *Config) EffectiveMultipartMaxAge() time.Duration {
	if cfg.MultipartMaxAge > 0 {
		return time.Duration(cfg.MultipartMaxAge) * time.Second
	}
	if cfg.MultipartMaxAge < 0 {
		return 0
	}
	return DefaultMultipartMaxAge
}

// Validate checks the configuration for obvious mistakes that would
// otherwise surface as confusing runtime errors. It is called by
// NewServer; callers that build a Config by hand can invoke it
// themselves before passing it in.
func (cfg *Config) Validate() error {
	if cfg.HealthPath != "" {
		if !strings.HasPrefix(cfg.HealthPath, "/") {
			return fmt.Errorf("server: HealthPath %q must start with %q", cfg.HealthPath, "/")
		}
		if cfg.HealthPath == "/" {
			return fmt.Errorf("server: HealthPath %q must have at least one path segment", cfg.HealthPath)
		}
	}

	for _, d := range cfg.Domains {
		if d == "" || strings.HasPrefix(d, ".") || strings.HasSuffix(d, ".") || strings.ContainsAny(d, ":/* \t") {
			return fmt.Errorf("server: domain %q must be a host name without port, wildcard or leading/trailing dot", d)
		}
	}

	if cfg.User == AnonymousAccessKeyID {
		return fmt.Errorf("server: User must not be %q; the anonymous principal is only configurable via a Users entry, which enforces the read-only action restriction", AnonymousAccessKeyID)
	}

	seen := make(map[string]bool, len(cfg.Users)+1)
	if cfg.User != "" {
		seen[cfg.User] = true
	}
	for i, u := range cfg.Users {
		if u.AccessKeyID == "" {
			return fmt.Errorf("server: users[%d]: access_key_id must not be empty", i)
		}
		isAnonymous := u.AccessKeyID == AnonymousAccessKeyID
		if isAnonymous {
			if u.SecretAccessKey != "" {
				return fmt.Errorf("server: users[%d] (%s): secret_access_key must be empty for the anonymous principal", i, u.AccessKeyID)
			}
			if u.Policy == nil {
				return fmt.Errorf("server: users[%d] (%s): policy is required for the anonymous principal", i, u.AccessKeyID)
			}
		} else if u.SecretAccessKey == "" {
			return fmt.Errorf("server: users[%d] (%s): secret_access_key must not be empty", i, u.AccessKeyID)
		}
		if seen[u.AccessKeyID] {
			return fmt.Errorf("server: duplicate access_key_id %q", u.AccessKeyID)
		}
		seen[u.AccessKeyID] = true
		if u.Policy != nil {
			if err := u.Policy.Validate(); err != nil {
				return fmt.Errorf("server: users[%d] (%s): %w", i, u.AccessKeyID, err)
			}
			if isAnonymous {
				if err := validateAnonymousPolicyActions(u.Policy); err != nil {
					return fmt.Errorf("server: users[%d] (%s): %w", i, u.AccessKeyID, err)
				}
			}
		}
	}
	return nil
}

// anonymousAllowedActions is the fixed set of s3:* actions permitted in an
// anonymous principal's policy: read-only object access, listing, and
// s3:ListAllMyBuckets (needed to Deny it -- see the doc comment below).
// Write and delete are never allowed, regardless of what the policy's
// Statement list contains.
var anonymousAllowedActions = map[string]bool{
	ActionGetObject:        true,
	ActionListBucket:       true,
	ActionListAllMyBuckets: true,
}

// validateAnonymousPolicyActions restricts the anonymous principal's policy
// to anonymousAllowedActions, so a "*" entry can only ever grant
// unauthenticated read/list access. Without this, the existing "nil Policy =
// full access" convention combined with a permissive Action wildcard could
// turn a single Users entry into an all-buckets, all-actions public grant.
//
// s3:ListAllMyBuckets is allowed here even though it grants nothing on its
// own (S3Action always defers GET / to FilterBucketNames -- see its doc
// comment) so that an anonymous policy can carry an explicit Deny on it.
// Once s3:ListBucket became grantable to "*", FilterBucketNames -- shared by
// every principal -- started including anonymously-listable buckets in
// unauthenticated GET / (name + creation date), which was previously
// impossible since "*" could never hold s3:ListBucket. A Deny here is the
// same documented escape hatch other principals already have (see
// ExplicitlyDeniedListAllMyBuckets and "Known gaps and quirks" in
// docs/users-policy.md) to hard-block that endpoint while still allowing
// per-bucket listing.
func validateAnonymousPolicyActions(p *Policy) error {
	for i, stmt := range p.Statement {
		for _, action := range stmt.Action {
			if !anonymousAllowedActions[action] {
				return fmt.Errorf("policy: statement[%d]: anonymous principal only supports Action %q, %q, or %q, got %q", i, ActionGetObject, ActionListBucket, ActionListAllMyBuckets, action)
			}
		}
	}
	return nil
}

func DefaultConfig() *Config {
	return &Config{
		Config: s2.Config{
			Type: s2.TypeOSFS,
			Root: DefaultRoot,
		},
		Listen:        ":9000",
		ConsoleListen: ":9001",
		HealthPath:    "/healthz",
	}
}

func (cfg *Config) LoadFile(filename string) error {
	data, err := os.ReadFile(filepath.Clean(filename))
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, cfg); err != nil {
		return fmt.Errorf("%s: %w", filename, err)
	}
	return nil
}

func (cfg *Config) LoadEnv() error {
	if listen := os.Getenv(EnvS2ServerListen); listen != "" {
		cfg.Listen = listen
	}
	if v, ok := os.LookupEnv(EnvS2ServerConsoleListen); ok {
		// LookupEnv so the operator can explicitly disable the console
		// listener with an empty value, distinct from "unset".
		cfg.ConsoleListen = v
	}
	if v, ok := os.LookupEnv(EnvS2ServerHealthPath); ok {
		cfg.HealthPath = v
	}
	if typ := os.Getenv(EnvS2ServerType); typ != "" {
		cfg.Type = s2.Type(typ)
	}
	if root := os.Getenv(EnvS2ServerRoot); root != "" {
		cfg.Root = root
	}
	if v := os.Getenv(EnvS2ServerExtra); v != "" {
		var extra json.RawMessage
		if err := json.Unmarshal([]byte(v), &extra); err != nil {
			return fmt.Errorf("invalid %s: %w", EnvS2ServerExtra, err)
		}
		cfg.Extra = extra
	}
	if err := loadEnvSection(EnvS2ServerOSFS, &cfg.OSFS); err != nil {
		return err
	}
	if err := loadEnvSection(EnvS2ServerS3, &cfg.S3); err != nil {
		return err
	}
	if err := loadEnvSection(EnvS2ServerGCS, &cfg.GCS); err != nil {
		return err
	}
	if err := loadEnvSection(EnvS2ServerAzblob, &cfg.Azblob); err != nil {
		return err
	}
	if v := os.Getenv(EnvS2ServerMaxUploadSize); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid %s: %w", EnvS2ServerMaxUploadSize, err)
		}
		cfg.MaxUploadSize = n
	}
	if v := os.Getenv(EnvS2ServerMaxPreviewSize); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid %s: %w", EnvS2ServerMaxPreviewSize, err)
		}
		cfg.MaxPreviewSize = n
	}
	if v := os.Getenv(EnvS2ServerMultipartMaxAge); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid %s: %w", EnvS2ServerMultipartMaxAge, err)
		}
		cfg.MultipartMaxAge = n
	}
	if v := os.Getenv(EnvS2ServerUser); v != "" {
		cfg.User = v
	}
	if v := os.Getenv(EnvS2ServerPassword); v != "" {
		cfg.Password = v
	}
	if v := os.Getenv(EnvS2ServerBuckets); v != "" {
		cfg.Buckets = splitList(v)
	}
	if v := os.Getenv(EnvS2ServerDomains); v != "" {
		cfg.Domains = splitList(v)
	}
	if v := os.Getenv(EnvS2ServerLogLevel); v != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(v)); err != nil {
			return fmt.Errorf("invalid %s: %w", EnvS2ServerLogLevel, err)
		}
	}
	return nil
}

// loadEnvSection replaces *section as a whole with the JSON in env var name, if set; JSON null clears it.
func loadEnvSection[T any](name string, section **T) error {
	v := os.Getenv(name)
	if v == "" {
		return nil
	}
	var decoded *T
	if err := json.Unmarshal([]byte(v), &decoded); err != nil {
		return fmt.Errorf("invalid %s: %w", name, err)
	}
	*section = decoded
	return nil
}
