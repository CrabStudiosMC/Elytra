package cmd

import (
	"crypto/tls"
	"errors"
	"fmt"
	log2 "log"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"time"

	"github.com/NYTimes/logrotate"
	"github.com/apex/log"
	"github.com/apex/log/handlers/multi"
	"github.com/mitchellh/colorstring"
	"github.com/spf13/cobra"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/internal/cron"
	"github.com/pyrohost/elytra/src/jobs"
	"github.com/pyrohost/elytra/src/loggers/cli"
	"github.com/pyrohost/elytra/src/system"
)

var (
	configPath = config.DefaultLocation
	debug      = false
)

var rootCommand = &cobra.Command{
	Use:   "elytra",
	Short: "Runs the API server allowing programmatic control of game servers for Crabodactyl.",
	PreRun: func(cmd *cobra.Command, args []string) {
		initConfig()
		initLogging()
		if tls, _ := cmd.Flags().GetBool("auto-tls"); tls {
			if host, _ := cmd.Flags().GetString("tls-hostname"); host == "" {
				fmt.Println("A TLS hostname must be provided when running elytra with automatic TLS, e.g.:\n\n    ./elytra --auto-tls --tls-hostname my.example.com")
				os.Exit(1)
			}
		}
	},
	Run: rootCmdRun,
}

var versionCommand = &cobra.Command{
	Use:   "version",
	Short: "Prints the current executable version and exits.",
	Run: func(cmd *cobra.Command, _ []string) {
		fmt.Printf("elytra v%s for Crabodactyl\nSource: https://github.com/CrabStudiosMC/Elytra\nCopyright © 2024 - %d Pyro Inc.\nBased on Pterodactyl Wings © 2018 - 2024 Dane Everitt & Contributors\n", system.Version, time.Now().Year())
	},
}

var jobsReadyForDowngradeCommand = &cobra.Command{
	Use:   "jobs-ready-for-downgrade",
	Short: "Verify that durable jobs can be safely ignored by an older Elytra release.",
	Long: "Stop Elytra, run this command, and only install a pre-persistence Elytra " +
		"release when it exits successfully. The check holds the daemon job-state lock " +
		"and refuses downgrade while jobs, recovery checkpoints, or callbacks remain unresolved.",
	Args: cobra.NoArgs,
	RunE: func(cmd *cobra.Command, _ []string) error {
		initConfig()
		statePath := config.Get().System.GetJobsPath()
		stateLock, err := jobs.AcquireStateLock(statePath)
		if err != nil {
			return fmt.Errorf("cannot verify downgrade readiness: %w", err)
		}
		defer stateLock.Close()
		if err := jobs.CheckDowngradeReadiness(statePath); err != nil {
			return err
		}
		fmt.Fprintln(cmd.OutOrStdout(), "durable job state is drained; downgrade readiness verified")
		return nil
	},
}

func Execute() {
	if err := rootCommand.Execute(); err != nil {
		log2.Fatalf("failed to execute command: %s", err)
	}
}

func init() {
	rootCommand.PersistentFlags().StringVar(&configPath, "config", config.DefaultLocation, "set the location for the configuration file")
	rootCommand.PersistentFlags().BoolVar(&debug, "debug", false, "pass in order to run elytra in debug mode")

	// Flags specifically used when running the API.
	rootCommand.Flags().Bool("pprof", false, "if the pprof profiler should be enabled. The profiler will bind to localhost:6060 by default")
	rootCommand.Flags().Int("pprof-block-rate", 0, "enables block profile support, may have performance impacts")
	rootCommand.Flags().Int("pprof-port", 6060, "If provided with --pprof, the port it will run on")
	rootCommand.Flags().Bool("auto-tls", false, "pass in order to have elytra generate and manage its own SSL certificates using Let's Encrypt")
	rootCommand.Flags().String("tls-hostname", "", "required with --auto-tls, the FQDN for the generated SSL certificate")
	rootCommand.Flags().Bool("ignore-certificate-errors", false, "ignore certificate verification errors when executing API calls")

	rootCommand.AddCommand(versionCommand)
	rootCommand.AddCommand(configureCmd)
	rootCommand.AddCommand(newDiagnosticsCommand())
	rootCommand.AddCommand(jobsReadyForDowngradeCommand)
}

func rootCmdRun(cmd *cobra.Command, _ []string) {
	printLogo()
	log.Debug("running in debug mode")
	log.WithField("config_file", configPath).Info("loading configuration from file")

	if ok, _ := cmd.Flags().GetBool("ignore-certificate-errors"); ok {
		log.Warn("running with --ignore-certificate-errors: TLS certificate host chains and name will not be verified")
		http.DefaultTransport.(*http.Transport).TLSClientConfig = &tls.Config{
			InsecureSkipVerify: true,
		}
	}

	if err := config.ConfigureTimezone(); err != nil {
		log.WithField("error", err).Fatal("failed to detect system timezone or use supplied configuration value")
		return
	}
	log.WithField("timezone", config.Get().System.Timezone).Info("configured elytra with system timezone")
	if err := config.ConfigureDirectories(); err != nil {
		log.WithField("error", err).Fatal("failed to configure system directories for elytra")
		return
	}
	jobStateLock, err := jobs.AcquireStateLock(config.Get().System.GetJobsPath())
	if err != nil {
		log.WithError(err).Fatal("failed to acquire the durable job-state lock; another Elytra process may still be running")
		return
	}
	defer jobStateLock.Close()

	config.Update(func(c *config.Configuration) {
		if err := c.System.Backups.Rustic.Local.ResolveMount(); err != nil {
			log.WithError(err).Error("local backups unavailable")
		}
	})
	cleanBackupFiles()
	configureSystemUser()
	if err := config.EnableLogRotation(); err != nil {
		log.WithField("error", err).Fatal("failed to configure log rotation on the system")
	}
	checkRusticBinary()

	ctx := cmd.Context()
	manager := loadServerManager(ctx)
	sys := config.Get().System
	deletionCleanups := reconcileDeletions(manager, &sys)
	configureDocker(ctx)

	// Quarantine interrupted restores before booting servers or accepting requests.
	jobManager := loadJobs(ctx, manager, sys.GetJobsPath())
	skipPanelStateReset := jobManager.HasUnresolvedRestoreRecovery()
	bootstrapServers(ctx, manager)
	defer func() {
		for _, s := range manager.All() {
			s.CtxCancel()
		}
	}()

	if err := os.MkdirAll(sys.ArchiveDirectory, 0o700); err != nil {
		log.WithField("error", err).Error("failed to create archive directory")
	}
	if err := os.MkdirAll(sys.BackupDirectory, 0o700); err != nil {
		log.WithField("error", err).Error("failed to create backup directory")
	}

	autoTLS, _ := cmd.Flags().GetBool("auto-tls")
	hostname, _ := cmd.Flags().GetString("tls-hostname")
	if !autoTLS {
		hostname = ""
	}

	// Recovery workers must be running before SFTP and HTTP admit new work.
	deletionCleanups.Start(ctx)
	defer deletionCleanups.Stop()
	jobManager.Start()
	defer jobManager.Stop()

	scheduler, err := cron.Scheduler(ctx, manager)
	if err != nil {
		log.WithField("error", err).Fatal("failed to initialize cron system")
	}
	log.WithField("subsystem", "cron").Info("starting cron processes")
	scheduler.StartAsync()

	httpConnections, sftpConnections := connectionLimits()
	log.WithFields(log.Fields{"http": httpConnections, "sftp": sftpConnections}).Info("limiting open connections; raise the open file limit for Elytra to allow more")

	go serveSFTP(manager, sftpConnections)
	go resetPanelState(ctx, manager.Client(), skipPanelStateReset)
	serveHTTP(cmd, manager, jobManager, httpConnections, sys.RootDirectory, hostname)
}

// Reads the configuration from the disk and then sets up the global singleton
// with all the configuration values.
func initConfig() {
	if !filepath.IsAbs(configPath) {
		d, err := filepath.Abs(configPath)
		if err != nil {
			log2.Fatalf("cmd/root: failed to get path to config file: %s", err)
		}
		configPath = d
	}

	// Try to load configuration from the file first. If it doesn't exist, or
	// if values required to connect to the Panel are missing, fall back to
	// reading from environment variables using the ELYTRA_ prefix.
	err := config.FromFile(configPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			// Attempt to load from environment variables instead of exiting
			// immediately. This supports containerized deployments where a
			// config file may not be present.
			log2.Printf("cmd/root: configuration file not found (%s), attempting to load from environment variables...", configPath)
			if err := config.FromEnv(); err != nil {
				log2.Fatalf("cmd/root: failed to load configuration from environment: %s", err)
			}
		} else {
			log2.Fatalf("cmd/root: error while reading configuration file: %s", err)
		}
	}

	// Validate we have required configuration; if not, try merging env vars
	// into the loaded config (useful when some values are stored in env).
	if err := config.ValidateRequired(config.Get()); err != nil {
		// Merge environment variables into the existing config and validate again.
		log2.Printf("cmd/root: configuration incomplete: %s, attempting to merge environment variables...", err)
		if err := config.MergeEnv(config.Get()); err != nil {
			log2.Fatalf("cmd/root: failed to merge environment variables: %s", err)
		}
		if err := config.ValidateRequired(config.Get()); err != nil {
			log2.Fatalf("cmd/root: configuration validation failed: %s", err)
		}
	}
	if debug && !config.Get().Debug {
		config.SetDebugViaFlag(debug)
	}
}

// Configures the global logger for Zap so that we can call it from any location
// in the code without having to pass around a logger instance.
func initLogging() {
	dir := config.Get().System.LogDirectory
	if err := os.MkdirAll(path.Join(dir, "/install"), 0o700); err != nil {
		log2.Fatalf("cmd/root: failed to create install directory path: %s", err)
	}
	p := filepath.Join(dir, "/elytra.log")
	w, err := logrotate.NewFile(p)
	if err != nil {
		log2.Fatalf("cmd/root: failed to create elytra log: %s", err)
	}
	log.SetLevel(log.InfoLevel)
	if config.Get().Debug {
		log.SetLevel(log.DebugLevel)
	}
	log.SetHandler(multi.New(cli.Default, cli.New(w.File, false)))
	log.WithField("path", p).Info("writing log files to disk")
}

// Prints the elytra logo, nothing special here!
func printLogo() {
	fmt.Printf(colorstring.Color(`
[magenta][bold]
 ██████████ ████              █████
░░███░░░░░█░░███             ░░███
 ░███  █ ░  ░███  █████ ████ ███████   ████████   ██████
 ░██████    ░███ ░░███ ░███ ░░░███░   ░░███░░███ ░░░░░███
 ░███░░█    ░███  ░███ ░███   ░███     ░███ ░░░   ███████
 ░███ ░   █ ░███  ░███ ░███   ░███ ███ ░███      ███░░███
 ██████████ █████ ░░███████   ░░█████  █████    ░░████████
░░░░░░░░░░ ░░░░░   ░░░░░███    ░░░░░  ░░░░░      ░░░░░░░░
                   ███ ░███
                  ░░██████
                   ░░░░░░
[reset]

[dim]Elytra v%s for Crabodactyl
Copyright © 2018 - 2024 Dane Everitt & Contributors
Copyright © 2024 - %d Pyro Inc. & Contributors

Website:  https://github.com/CrabStudiosMC/Crabodactyl
 Source:  https://github.com/CrabStudiosMC/Elytra
License:  https://github.com/CrabStudiosMC/Elytra/blob/main/LICENSE

Portions of this software are made available under the terms of the MIT license.
Contributions by Pyro Inc. and Crab Studios are licensed under the terms
of the GNU Affero General Public License (AGPL).

Both license notices shall be included in all copies or substantial portions
of the Software.[reset]%s`), system.Version, time.Now().Year(), "\n\n")
}

func exitWithConfigurationNotice() {
	fmt.Printf(colorstring.Color(`
[_red_][white][bold]Error: Configuration File Not Found[reset]

Elytra was not able to locate your configuration file, and therefore is not
able to complete its boot process. Please ensure you have copied your instance
configuration file into the default location below.

Default Location: %s

[yellow]This is not a bug with this software. Please do not make a bug report
for this issue, it will be closed.[reset]

`), config.DefaultLocation)
	os.Exit(1)
}
