package cron

import (
	"context"
	"time"

	"emperror.dev/errors"
	"github.com/apex/log"
	"github.com/go-co-op/gocron"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/system"
)

const ErrCronRunning = errors.Sentinel("cron: job already running")

var o system.AtomicBool

// Scheduler configures the internal cronjob system for Elytra and returns the scheduler
// instance to the caller. This should only be called once per application lifecycle, additional
// calls will result in an error being returned.
func Scheduler(ctx context.Context, m *server.Manager) (*gocron.Scheduler, error) {
	if !o.SwapIf(true) {
		return nil, errors.New("cron: cannot call scheduler more than once in application lifecycle")
	}
	location, err := time.LoadLocation(config.Get().System.Timezone)
	if err != nil {
		return nil, errors.Wrap(err, "cron: failed to parse configured system timezone")
	}

	activity := activityCron{
		mu:      system.NewAtomicBool(false),
		manager: m,
		max:     config.Get().System.ActivitySendCount,
	}

	sftp := sftpCron{
		mu:      system.NewAtomicBool(false),
		manager: m,
		max:     config.Get().System.ActivitySendCount,
	}

	s := gocron.NewScheduler(location)
	l := log.WithField("subsystem", "cron")

	interval := time.Duration(config.Get().System.ActivitySendInterval) * time.Second
	l.WithField("interval", interval).Info("configuring system crons")

	_, _ = s.Tag("activity").Every(interval).Do(func() {
		l.WithField("cron", "activity").Debug("sending internal activity events to Panel")
		if err := activity.Run(ctx); err != nil {
			if errors.Is(err, ErrCronRunning) {
				l.WithField("cron", "activity").Warn("activity process is already running, skipping...")
			} else {
				l.WithField("cron", "activity").WithField("error", err).Error("activity process failed to execute")
			}
		}
	})

	_, _ = s.Tag("sftp").Every(interval).Do(func() {
		l.WithField("cron", "sftp").Debug("sending sftp events to Panel")
		if err := sftp.Run(ctx); err != nil {
			if errors.Is(err, ErrCronRunning) {
				l.WithField("cron", "sftp").Warn("sftp events process already running, skipping...")
			} else {
				l.WithField("cron", "sftp").WithField("error", err).Error("sftp events process failed to execute")
			}
		}
	})

	// Backup integrity checks. The index-only pass runs daily and is fast.
	// The subset-read pass runs weekly and actually downloads & decrypts a
	// random sample of pack files — slower and uses bandwidth on S3 backends,
	// but is what catches silent corruption.
	integrityFast := &integrityCheckCron{
		mu:                    system.NewAtomicBool(false),
		manager:               m,
		readDataSubsetPercent: 0,
	}
	integrityDeep := &integrityCheckCron{
		mu:                    system.NewAtomicBool(false),
		manager:               m,
		readDataSubsetPercent: 5,
	}

	_, _ = s.Tag("backup_integrity_fast").Every(1).Day().At("03:30").Do(func() {
		l.WithField("cron", "backup_integrity_fast").Debug("running daily index-only integrity check")
		if err := integrityFast.Run(ctx); err != nil && !errors.Is(err, ErrCronRunning) {
			l.WithField("cron", "backup_integrity_fast").WithField("error", err).Error("integrity check run failed")
		}
	})
	_, _ = s.Tag("backup_integrity_deep").Every(1).Week().Sunday().At("04:00").Do(func() {
		l.WithField("cron", "backup_integrity_deep").Debug("running weekly 5%-subset integrity check")
		if err := integrityDeep.Run(ctx); err != nil && !errors.Is(err, ErrCronRunning) {
			l.WithField("cron", "backup_integrity_deep").WithField("error", err).Error("integrity check run failed")
		}
	})

	return s, nil
}
