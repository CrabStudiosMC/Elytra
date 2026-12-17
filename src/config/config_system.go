package config

import "path"

// SystemConfiguration defines basic system configuration settings.
type SystemConfiguration struct {
	// The root directory where all of the elytra data is stored at.
	RootDirectory string `default:"/var/lib/elytra" json:"-" yaml:"root_directory"`

	// Directory where logs for server installations and other elytra events are logged.
	LogDirectory string `default:"/var/log/elytra" json:"-" yaml:"log_directory"`

	// Directory where the server data is stored at.
	Data string `default:"/var/lib/elytra/volumes" json:"-" yaml:"data"`

	// Directory where server archives for transferring will be stored.
	ArchiveDirectory string `default:"/var/lib/elytra/archives" json:"-" yaml:"archive_directory"`

	// Directory where local backups will be stored on the machine.
	BackupDirectory string `default:"/var/lib/elytra/backups" json:"-" yaml:"backup_directory"`

	// TmpDirectory specifies where temporary files for Elytra installation processes
	// and disk-backed backup downloads should be created. Backup downloads can require
	// enough free space for the complete uncompressed snapshot. Keep this on Elytra's
	// persistent data volume so a container restart cannot hide abandoned staging data
	// in the container overlay filesystem.
	TmpDirectory string `default:"/var/lib/elytra/tmp" json:"-" yaml:"tmp_directory"`

	// The user that should own all of the server files, and be used for containers.
	Username string `default:"pyrodactyl" yaml:"username"`

	// The timezone for this Elytra instance. This is detected by Elytra automatically if possible,
	// and falls back to UTC if not able to be detected. If you need to set this manually, that
	// can also be done.
	//
	// This timezone value is passed into all containers created by Elytra.
	Timezone string `yaml:"timezone"`

	// Definitions for the user that gets created to ensure that we can quickly access
	// this information without constantly having to do a system lookup.
	User struct {
		// Rootless controls settings related to rootless container daemons.
		Rootless struct {
			// Enabled controls whether rootless containers are enabled.
			Enabled bool `yaml:"enabled" default:"false"`
			// ContainerUID controls the UID of the user inside the container.
			// This should likely be set to 0 so the container runs as the user
			// running Elytra.
			ContainerUID int `yaml:"container_uid" default:"0"`
			// ContainerGID controls the GID of the user inside the container.
			// This should likely be set to 0 so the container runs as the user
			// running Elytra.
			ContainerGID int `yaml:"container_gid" default:"0"`
		} `yaml:"rootless"`

		Uid int `yaml:"uid" default:"8888"`
		Gid int `yaml:"gid" default:"8888"`
	} `yaml:"user"`

	// Passwd controls the mounting of a generated passwd files into containers started by Elytra.
	Passwd struct {
		// Enable controls whether generated passwd files should be mounted into containers.
		//
		// By default this option is disabled and Elytra will not mount any additional passwd
		// files into containers.
		Enable bool `yaml:"enabled" default:"false"`

		// Directory is the directory on disk where the generated passwd files will be stored.
		// This directory may be temporary as it will be re-created whenever Elytra is started.
		//
		// This path **WILL** be both written to by Elytra and mounted into containers created by
		// Elytra. If you are running Elytra itself in a container, this path will need to be mounted
		// into the Elytra container as the exact path on the host, which should match the value
		// specified here. If you are using SELinux, you will need to make sure this file has the
		// correct SELinux context in order for containers to use it.
		Directory string `yaml:"directory" default:"/run/elytra/etc"`
	} `yaml:"passwd"`

	// MachineID controls the mounting of a generated `/etc/machine-id` file into containers started by Wings.
	MachineID struct {
		// Enable controls whether a generated machine-id file should be mounted
		// into containers.
		//
		// By default this option is enabled and Wings will mount an additional
		// machine-id file into containers.
		Enable bool `yaml:"enabled" default:"true"`

		// Directory is the directory on disk where the generated machine-id files will be stored.
		// This directory may be temporary as it will be re-created whenever Wings is started.
		//
		// This path **WILL** be both written to by Wings and mounted into containers created by
		// Wings. If you are running Wings itself in a container, this path will need to be mounted
		// into the Wings container as the exact path on the host, which should match the value
		// specified here. If you are using SELinux, you will need to make sure this file has the
		// correct SELinux context in order for containers to use it.
		Directory string `yaml:"directory" default:"/run/elytra/machine-id"`
	} `yaml:"machine_id"`

	// The amount of time in seconds that can elapse before a server's disk space calculation is
	// considered stale and a re-check should occur. DANGER: setting this value too low can seriously
	// impact system performance and cause massive I/O bottlenecks and high CPU usage for the Elytra
	// process.
	//
	// Set to 0 to disable disk checking entirely. This will always return 0 for the disk space used
	// by a server and should only be set in extreme scenarios where performance is critical and
	// disk usage is not a concern.
	DiskCheckInterval int64 `default:"150" yaml:"disk_check_interval"`

	// ActivitySendInterval is the amount of time that should ellapse between aggregated server activity
	// being sent to the Panel. By default this will send activity collected over the last minute. Keep
	// in mind that only a fixed number of activity log entries, defined by ActivitySendCount, will be sent
	// in each run.
	ActivitySendInterval int `default:"60" yaml:"activity_send_interval"`

	// ActivitySendCount is the number of activity events to send per batch.
	ActivitySendCount int `default:"100" yaml:"activity_send_count"`

	// If set to true, file permissions for a server will be checked when the process is
	// booted. This can cause boot delays if the server has a large amount of files. In most
	// cases disabling this should not have any major impact unless external processes are
	// frequently modifying a servers' files.
	CheckPermissionsOnBoot bool `default:"true" yaml:"check_permissions_on_boot"`

	// If set to false Elytra will not attempt to write a log rotate configuration to the disk
	// when it boots and one is not detected.
	EnableLogRotate bool `default:"true" yaml:"enable_log_rotate"`

	// The number of lines to send when a server connects to the websocket.
	WebsocketLogCount int `default:"150" yaml:"websocket_log_count"`

	Sftp SftpConfiguration `yaml:"sftp"`

	CrashDetection CrashDetection `yaml:"crash_detection"`

	Backups Backups `yaml:"backups"`

	Transfers Transfers `yaml:"transfers"`

	OpenatMode string `default:"auto" yaml:"openat_mode"`
}

type CrashDetection struct {
	// CrashDetectionEnabled sets if crash detection is enabled globally for all servers on this node.
	CrashDetectionEnabled bool `default:"true" yaml:"enabled"`

	// Determines if Elytra should detect a server that stops with a normal exit code of
	// "0" as being crashed if the process stopped without any Elytra interaction. E.g.
	// the user did not press the stop button, but the process stopped cleanly.
	DetectCleanExitAsCrash bool `default:"true" yaml:"detect_clean_exit_as_crash"`

	// Timeout specifies the timeout between crashes that will not cause the server
	// to be automatically restarted, this value is used to prevent servers from
	// becoming stuck in a boot-loop after multiple consecutive crashes.
	Timeout int `default:"60" json:"timeout"`
}

// GetStatesPath returns the location of the JSON file that tracks server states.
func (sc *SystemConfiguration) GetStatesPath() string {
	return path.Join(sc.RootDirectory, "/states.json")
}

// GetJobsPath returns the location of the durable daemon job lifecycle state.
// The file contains pending/terminal jobs, request-id tombstones, and callback
// outbox entries and is written atomically with owner-only permissions.
func (sc *SystemConfiguration) GetJobsPath() string {
	return path.Join(sc.RootDirectory, "/jobs.json")
}

// GetDeletionCleanupPath returns the location of the durable server-deletion
// cleanup queue. This file can contain repository credentials and is therefore
// always written with owner-only permissions.
func (sc *SystemConfiguration) GetDeletionCleanupPath() string {
	return path.Join(sc.RootDirectory, "/deletion-cleanups.json")
}

// SftpConfiguration defines the configuration of the internal SFTP server.
type SftpConfiguration struct {
	// The bind address of the SFTP server.
	Address string `default:"0.0.0.0" json:"bind_address" yaml:"bind_address"`
	// The bind port of the SFTP server.
	Port int `default:"2022" json:"bind_port" yaml:"bind_port"`
	// If set to true, no write actions will be allowed on the SFTP server.
	ReadOnly bool `default:"false" yaml:"read_only"`
	// The maximum number of connections a single user may have open at once, or
	// zero to use the default of 32.
	MaxConnectionsPerUser int `json:"-" yaml:"max_connections_per_user"`
	// The maximum number of connections from a single IP address, or IPv6 /64
	// network, that may be authenticating at once, or zero to use the default of
	// 16. Raise this if clients connect through a proxy, since they then all
	// appear to come from the address of the proxy.
	MaxAuthenticatingConnectionsPerIP int `json:"-" yaml:"max_authenticating_connections_per_ip"`
}

type Transfers struct {
	// DownloadLimit imposes a Network I/O read limit when downloading a transfer archive.
	//
	// If the value is less than 1, the write speed is unlimited,
	// if the value is greater than 0, the write speed is the value in MiB/s.
	//
	// Defaults to 0 (unlimited)
	DownloadLimit int `default:"0" yaml:"download_limit"`
}
