package config

import (
	"fmt"
	"net/netip"
	"time"
)

type MediaAPI struct {
	Matrix *Global `yaml:"-"`

	// The MediaAPI database stores information about files uploaded and downloaded
	// by local users. It is only accessed by the MediaAPI.
	Database DatabaseOptions `yaml:"database,omitempty"`

	// The base path to where the media files will be stored. May be relative or absolute.
	//
	// Deprecated: use storage.local.base_path instead. Kept for backwards compatibility.
	BasePath Path `yaml:"base_path"`

	// The absolute base path to where media files will be stored.
	AbsBasePath Path `yaml:"-"`

	// Storage configures where media files and thumbnails are persisted.
	// If unset, the local filesystem backend is used and base_path is honored.
	Storage MediaStorage `yaml:"storage,omitempty"`

	// The maximum file size in bytes that is allowed to be stored on this server.
	// Note: if max_file_size_bytes is set to 0, the size is unlimited.
	// Note: if max_file_size_bytes is not set, it will default to 10485760 (10MB)
	MaxFileSizeBytes FileSizeBytes `yaml:"max_file_size_bytes,omitempty"`

	// Whether to dynamically generate thumbnails on-the-fly if the requested resolution is not already generated
	DynamicThumbnails bool `yaml:"dynamic_thumbnails"`

	// The maximum number of simultaneous thumbnail generators. default: 10
	MaxThumbnailGenerators int `yaml:"max_thumbnail_generators"`

	// A list of thumbnail sizes to be pre-generated for downloaded remote / uploaded content
	ThumbnailSizes []ThumbnailSize `yaml:"thumbnail_sizes"`

	// AsyncUploads configures asynchronous uploads, where a client reserves
	// an mxc:// URI with POST /create and uploads the content later.
	AsyncUploads AsyncUploads `yaml:"async_uploads,omitempty"`

	// URLPreview configures GET /_matrix/client/v1/media/preview_url, which
	// makes the server fetch URLs that clients send it.
	URLPreview URLPreview `yaml:"url_preview,omitempty"`
}

// URLPreview configures URL previews (MSC3916's preview_url endpoint).
type URLPreview struct {
	// Enabled turns URL previews on. Default: false, as previews make the
	// server fetch arbitrary URLs for its users.
	Enabled bool `yaml:"enabled"`
	// UserAgent overrides the user agent used for preview and image requests.
	UserAgent string `yaml:"user_agent,omitempty"`
	// IPRangeBlacklist lists CIDR ranges that are never fetched, in addition
	// to loopback, private, link-local and other non-public addresses.
	IPRangeBlacklist []string `yaml:"ip_range_blacklist,omitempty"`
	// IPRangeWhitelist lists non-public CIDR ranges that may be fetched
	// anyway, such as an internal wiki. The blacklist takes precedence.
	IPRangeWhitelist []string `yaml:"ip_range_whitelist,omitempty"`
	// MaxPageSizeBytes caps how much of a page is read. Default: 2 MiB.
	MaxPageSizeBytes FileSizeBytes `yaml:"max_page_size_bytes,omitempty"`
	// MaxImagePixels caps the pixel count of preview images before they are
	// stored or thumbnailed. Zero uses the default: 50 million pixels.
	MaxImagePixels int64 `yaml:"max_image_pixels,omitempty"`
	// CacheDuration is how long a preview is reused for the same URL.
	// Default: 1h.
	CacheDuration time.Duration `yaml:"cache_duration,omitempty"`
}

// Defaults for URL previews, also used when a value is unset.
const (
	DefaultURLPreviewMaxPageSizeBytes FileSizeBytes = 2 * 1024 * 1024
	DefaultURLPreviewMaxImagePixels   int64         = 50_000_000
	DefaultURLPreviewCacheDuration                  = time.Hour
)

// MaxPageSize returns how much of a page is read for a preview.
func (c URLPreview) MaxPageSize() FileSizeBytes {
	if c.MaxPageSizeBytes <= 0 {
		return DefaultURLPreviewMaxPageSizeBytes
	}
	return c.MaxPageSizeBytes
}

// MaxPixels returns the pixel cap for preview images.
func (c URLPreview) MaxPixels() int64 {
	if c.MaxImagePixels <= 0 {
		return DefaultURLPreviewMaxImagePixels
	}
	return c.MaxImagePixels
}

// CacheTTL returns how long a preview is reused.
func (c URLPreview) CacheTTL() time.Duration {
	if c.CacheDuration <= 0 {
		return DefaultURLPreviewCacheDuration
	}
	return c.CacheDuration
}

// IPRanges parses the black- and whitelist.
func (c URLPreview) IPRanges() (blacklist, whitelist []netip.Prefix, err error) {
	parse := func(name string, values []string) ([]netip.Prefix, error) {
		prefixes := make([]netip.Prefix, 0, len(values))
		for i, value := range values {
			prefix, err := netip.ParsePrefix(value)
			if err != nil {
				return nil, fmt.Errorf("media_api.url_preview.%s[%d]: %w", name, i, err)
			}
			prefixes = append(prefixes, prefix.Masked())
		}
		return prefixes, nil
	}
	if blacklist, err = parse("ip_range_blacklist", c.IPRangeBlacklist); err != nil {
		return nil, nil, err
	}
	if whitelist, err = parse("ip_range_whitelist", c.IPRangeWhitelist); err != nil {
		return nil, nil, err
	}
	return blacklist, whitelist, nil
}

// AsyncUploads contains the limits for asynchronous media uploads (MSC2246).
type AsyncUploads struct {
	// UnusedExpiry is how long a created mxc:// URI stays reserved for its
	// upload. Default: 24h.
	UnusedExpiry time.Duration `yaml:"unused_expiry"`
	// MaxPendingPerUser caps how many created but not yet uploaded mxc:// URIs
	// a single user may hold at once. Default: 10.
	MaxPendingPerUser int `yaml:"max_pending_per_user"`
	// MaxDownloadWait caps the timeout_ms a download may wait for pending
	// media to be uploaded. Default: 60s.
	MaxDownloadWait time.Duration `yaml:"max_download_wait"`
}

// Defaults for asynchronous media uploads, also used when a value is unset.
const (
	DefaultAsyncUploadUnusedExpiry      = 24 * time.Hour
	DefaultAsyncUploadMaxPendingPerUser = 10
	DefaultAsyncUploadMaxDownloadWait   = time.Minute
)

// Expiry returns how long a created mxc:// URI stays reserved.
func (c AsyncUploads) Expiry() time.Duration {
	if c.UnusedExpiry <= 0 {
		return DefaultAsyncUploadUnusedExpiry
	}
	return c.UnusedExpiry
}

// MaxPending returns how many pending uploads a user may hold at once.
func (c AsyncUploads) MaxPending() int {
	if c.MaxPendingPerUser <= 0 {
		return DefaultAsyncUploadMaxPendingPerUser
	}
	return c.MaxPendingPerUser
}

// MaxWait returns the longest a download waits for pending media.
func (c AsyncUploads) MaxWait() time.Duration {
	if c.MaxDownloadWait <= 0 {
		return DefaultAsyncUploadMaxDownloadWait
	}
	return c.MaxDownloadWait
}

// MediaStorage selects the backend used to persist media files.
type MediaStorage struct {
	// Type is either "local" or "s3".
	Type string `yaml:"type"`
	// Local contains options for the local filesystem backend.
	Local LocalStorage `yaml:"local,omitempty"`
	// S3 contains options for the S3-compatible backend.
	S3 S3Storage `yaml:"s3,omitempty"`
}

// LocalStorage contains configuration for the local filesystem backend.
type LocalStorage struct {
	// Shared asserts that every candidate mounts the same durable POSIX filesystem.
	Shared bool `yaml:"shared"`
	// BasePath is the path where media files are stored.
	BasePath Path `yaml:"base_path"`
}

// S3Storage contains configuration for the S3-compatible backend.
type S3Storage struct {
	// Endpoint is the S3 endpoint URL, e.g. "https://s3.amazonaws.com" or
	// "http://localhost:9000". If empty, the AWS regional endpoint is used.
	// The scheme (http/https) must be included.
	Endpoint string `yaml:"endpoint"`
	// Region is the AWS region, e.g. "us-east-1". Defaults to "us-east-1".
	Region string `yaml:"region"`
	// Bucket is the S3 bucket name.
	Bucket string `yaml:"bucket"`
	// AccessKeyID is the AWS access key ID.
	AccessKeyID string `yaml:"access_key_id"`
	// SecretAccessKey is the AWS secret access key.
	SecretAccessKey string `yaml:"secret_access_key"`
	// SessionToken is an optional AWS session token.
	SessionToken string `yaml:"session_token"`
	// PathStyle forces path-style S3 URLs instead of virtual-hosted-style.
	PathStyle bool `yaml:"path_style"`
	// Prefix is prepended to all object keys.
	Prefix string `yaml:"prefix"`
}

// DefaultMaxFileSizeBytes defines the default file size allowed in transfers.
var DefaultMaxFileSizeBytes = FileSizeBytes(10485760) //nolint:mnd

func (c *MediaAPI) Defaults(opts DefaultOpts) {
	c.MaxFileSizeBytes = DefaultMaxFileSizeBytes
	c.MaxThumbnailGenerators = 10
	c.AsyncUploads = AsyncUploads{
		UnusedExpiry:      DefaultAsyncUploadUnusedExpiry,
		MaxPendingPerUser: DefaultAsyncUploadMaxPendingPerUser,
		MaxDownloadWait:   DefaultAsyncUploadMaxDownloadWait,
	}
	if opts.Generate {
		c.ThumbnailSizes = []ThumbnailSize{
			{
				Width:        32, //nolint:mnd
				Height:       32, //nolint:mnd
				ResizeMethod: "crop",
			},
			{
				Width:        96, //nolint:mnd
				Height:       96, //nolint:mnd
				ResizeMethod: "crop",
			},
			{
				Width:        640, //nolint:mnd
				Height:       480, //nolint:mnd
				ResizeMethod: "scale",
			},
		}
		if !opts.SingleDatabase {
			c.Database.ConnectionString = "file:mediaapi.db"
		}
		c.BasePath = "./media_store"
		c.Storage.Type = "local"
		c.Storage.Local.BasePath = c.BasePath
	}
}

// StorageType returns the configured storage backend, normalising an empty
// value to "local" for backwards compatibility.
func (c *MediaAPI) StorageType() string {
	if c.Storage.Type == "" {
		return "local"
	}
	return c.Storage.Type
}

func (c *MediaAPI) Verify(configErrs *ConfigErrors) {
	checkPositive(configErrs, "media_api.max_file_size_bytes", int64(c.MaxFileSizeBytes))
	checkPositive(configErrs, "media_api.max_thumbnail_generators", int64(c.MaxThumbnailGenerators))
	checkPositive(configErrs, "media_api.async_uploads.unused_expiry", int64(c.AsyncUploads.UnusedExpiry))
	checkPositive(configErrs, "media_api.async_uploads.max_pending_per_user", int64(c.AsyncUploads.MaxPendingPerUser))
	checkPositive(configErrs, "media_api.async_uploads.max_download_wait", int64(c.AsyncUploads.MaxDownloadWait))

	if _, _, err := c.URLPreview.IPRanges(); err != nil {
		configErrs.Add(err.Error())
	}
	checkPositive(configErrs, "media_api.url_preview.max_image_pixels", c.URLPreview.MaxImagePixels)

	for i, size := range c.ThumbnailSizes {
		checkPositive(configErrs, fmt.Sprintf("media_api.thumbnail_sizes[%d].width", i), int64(size.Width))
		checkPositive(configErrs, fmt.Sprintf("media_api.thumbnail_sizes[%d].height", i), int64(size.Height))
	}

	switch c.StorageType() {
	case "local":
		basePath := string(c.Storage.Local.BasePath)
		if basePath == "" {
			basePath = string(c.BasePath)
		}
		checkNotEmpty(configErrs, "media_api.storage.local.base_path", basePath)
	case "s3":
		checkNotEmpty(configErrs, "media_api.storage.s3.bucket", c.Storage.S3.Bucket)
		// Region is optional and defaults to us-east-1 in NewS3FileStore.
	default:
		configErrs.Add(fmt.Sprintf("invalid media_api.storage.type: %q", c.Storage.Type))
	}

	if c.Matrix.DatabaseOptions.ConnectionString == "" {
		checkNotEmpty(configErrs, "media_api.database.connection_string", string(c.Database.ConnectionString))
	}
}
