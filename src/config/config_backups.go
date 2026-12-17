package config

type Backups struct {
	// WriteLimit imposes a Disk I/O write limit on backups to the disk, this affects all
	// backup drivers as the archiver must first write the file to the disk in order to
	// upload it to any external storage provider.
	//
	// If the value is less than 1, the write speed is unlimited,
	// if the value is greater than 0, the write speed is the value in MiB/s.
	//
	// Defaults to 0 (unlimited)
	WriteLimit int `default:"0" yaml:"write_limit"`

	// CompressionLevel determines how much backups created by elytra should be compressed.
	//
	// "none" -> no compression will be applied
	// "best_speed" -> uses gzip level 1 for fast speed
	// "best_compression" -> uses gzip level 9 for minimal disk space useage
	//
	// Defaults to "best_speed" (level 1)
	CompressionLevel string `default:"best_speed" yaml:"compression_level"`

	// DownloadConcurrency is the maximum number of Rustic backup archives that
	// may be reconstructed concurrently by this node. Each active stream consumes
	// S3 bandwidth, CPU, and a Rustic process, so this must remain bounded.
	DownloadConcurrency int `default:"2" json:"-" yaml:"download_concurrency"`

	// DownloadAdmissionTimeout is the maximum number of seconds a signed backup
	// request may wait for the server's repository lease before Elytra asks the
	// user to retry with a fresh signed URL.
	DownloadAdmissionTimeout int `default:"30" json:"-" yaml:"download_admission_timeout"`

	// DownloadTimeout is the maximum total lifetime of a Rustic download in
	// seconds. The generous default still bounds abandoned work while allowing a
	// 50 GiB archive to download at roughly 0.6 MiB/s.
	DownloadTimeout int `default:"86400" json:"-" yaml:"download_timeout"`

	// DownloadWriteIdleTimeout is the maximum number of seconds a single network
	// write may make no progress before the stalled client is disconnected.
	DownloadWriteIdleTimeout int `default:"120" json:"-" yaml:"download_write_idle_timeout"`

	// Rustic configuration for backup repositories.
	//
	// This entire subtree is node-local operator configuration (binary path,
	// repository filesystem paths, storage credentials) and must never be
	// settable by the Panel via POST /api/update — otherwise a holder of the
	// node token could repoint BinaryPath at an arbitrary executable or redirect
	// repository paths outside their jail (CWE-552, same class as the
	// arbitrary-file advisory GHSA-gqmf-jqgv-v8fw). json:"-" keeps it loadable
	// only from the local config file via the yaml tags.
	Rustic RusticConfiguration `json:"-" yaml:"rustic"`
}

// RusticConfiguration defines the configuration for rustic backup repositories
type RusticConfiguration struct {
	// The binary path for the rustic executable. json:"-" so it can never be
	// repointed at an arbitrary executable via POST /api/update (CWE-552).
	BinaryPath string `default:"rustic" json:"-" yaml:"binary_path"`

	// Local repository configuration
	Local LocalRepositoryConfig `yaml:"local"`

	// S3 repository configuration
	S3 S3RepositoryConfig `yaml:"s3"`

	// Repository version to use when initializing new repositories
	RepositoryVersion int `default:"2" yaml:"repository_version"`

	// Pack size configuration for performance tuning
	TreePackSizeMB int `default:"4" yaml:"tree_pack_size_mb"`
	DataPackSizeMB int `default:"32" yaml:"data_pack_size_mb"`

	// PruneTimeout is the maximum lifetime, in seconds, of a repository prune.
	// Large S3 repositories routinely need longer than the historical 30 minute
	// hard limit. The operation is durable and replay-safe, but it still needs a
	// finite operator-controlled ceiling so a wedged backend cannot occupy the
	// per-server repository lease forever.
	PruneTimeout int `default:"21600" json:"-" yaml:"prune_timeout"`

	// PruneCleanupTimeout is a separate ceiling, in seconds, for permanently
	// removing obsolete S3 object versions and incomplete multipart uploads
	// after Rustic itself has completed. Keeping a distinct budget prevents a
	// long Rustic pass from starving the native cleanup phase.
	PruneCleanupTimeout int `default:"3600" json:"-" yaml:"prune_cleanup_timeout"`

	// DeleteAllTimeout is the maximum lifetime, in seconds, of one authoritative
	// repository purge. Large versioned buckets can contain many more objects
	// than the current repository index reports, so the default is deliberately
	// generous while remaining finite.
	DeleteAllTimeout int `default:"86400" json:"-" yaml:"delete_all_timeout"`

	// IntegrityCheckTimeout is the maximum lifetime, in seconds, of one
	// repository integrity job. Full S3 checks can legitimately run for hours,
	// but a finite node-local ceiling prevents a wedged backend from retaining
	// the per-server repository lease forever.
	IntegrityCheckTimeout int `default:"86400" json:"-" yaml:"integrity_check_timeout"`
}

// LocalRepositoryConfig defines configuration for local rustic repositories
type LocalRepositoryConfig struct {
	// Whether local backups are enabled
	Enabled bool `default:"true" yaml:"enabled"`

	// Base directory for local repositories. json:"-" so it can never be set to
	// a path outside the jail via POST /api/update (CWE-552).
	RepositoryPath string `default:"/var/lib/pterodactyl/rustic-repos" json:"-" yaml:"repository_path"`

	// Whether to use hot/cold storage setup for local repos
	UseColdStorage bool `default:"false" yaml:"use_cold_storage"`

	// Path for hot storage if using cold storage setup. json:"-" so it can never
	// be set to a path outside the jail via POST /api/update (CWE-552).
	HotRepositoryPath string `json:"-" yaml:"hot_repository_path"`
}

// S3RepositoryConfig defines configuration for S3 rustic repositories
type S3RepositoryConfig struct {
	// Whether S3 backups are enabled
	Enabled bool `default:"false" yaml:"enabled"`

	// S3 endpoint URL (leave empty for AWS S3)
	Endpoint string `yaml:"endpoint"`

	// Optional bucket-scoped HTTP endpoint for object reads.
	ReadEndpoint string `yaml:"read_endpoint"`

	// S3 region
	Region string `default:"us-east-1" yaml:"region"`

	// S3 bucket name
	Bucket string `yaml:"bucket"`

	// Whether to use hot/cold storage setup for S3
	UseColdStorage bool `default:"false" yaml:"use_cold_storage"`

	// Hot bucket name if using cold storage setup
	HotBucket string `yaml:"hot_bucket"`

	// Storage class for cold storage
	ColdStorageClass string `default:"GLACIER" yaml:"cold_storage_class"`

	// Force path-style addressing (required for some S3-compatible services)
	// Set to true for MinIO, some custom S3 implementations
	ForcePathStyle bool `default:"false" yaml:"force_path_style"`

	// Disable SSL/TLS (only for development/testing)
	DisableSSL bool `default:"false" yaml:"disable_ssl"`

	// Custom CA certificate path for self-signed certificates
	CACertPath string `yaml:"ca_cert_path"`
}
