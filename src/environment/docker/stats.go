package docker

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"strings"
	"time"

	"emperror.dev/errors"
	"github.com/docker/docker/api/types/container"

	"github.com/pyrohost/elytra/src/environment"
)

// Uptime returns the current uptime of the container in milliseconds. If the
// container is not currently running this will return 0.
func (e *Environment) Uptime(ctx context.Context) (int64, error) {
	ins, err := e.ContainerInspect(ctx)
	if err != nil {
		return 0, errors.Wrap(err, "environment: could not inspect container")
	}
	if !ins.State.Running {
		return 0, nil
	}
	started, err := time.Parse(time.RFC3339, ins.State.StartedAt)
	if err != nil {
		return 0, errors.Wrap(err, "environment: failed to parse container start time")
	}
	return time.Since(started).Milliseconds(), nil
}

// Attach to the instance and then automatically emit an event whenever the resource usage for the
// server process changes.
func (e *Environment) pollResources(ctx context.Context) (err error) {
	if e.st.Load() == environment.ProcessOfflineState {
		return errors.New("cannot enable resource polling on a stopped server")
	}

	// Recover from any panic within this detached goroutine. A panic in the stats
	// decode loop would otherwise crash the entire daemon since there is no recover
	// further up the stack. Convert it into an error so the loop exits cleanly.
	defer func() {
		if rec := recover(); rec != nil {
			e.log().WithField("error", rec).Error("recovered from panic during environment resource polling")
			err = errors.Errorf("environment/docker: recovered from panic during resource polling: %v", rec)
		}
	}()

	e.log().Info("starting resource polling for container")
	defer e.log().Debug("stopped resource polling for container")

	stats, err := e.client.ContainerStats(ctx, e.Id, true)
	if err != nil {
		return err
	}
	defer stats.Body.Close()

	uptime, err := e.Uptime(ctx)
	if err != nil {
		e.log().WithField("error", err).Warn("failed to calculate container uptime")
	}

	var diskIO diskIOSampler
	dec := json.NewDecoder(stats.Body)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			var v container.StatsResponse
			if err := dec.Decode(&v); err != nil {
				if err != io.EOF && !errors.Is(err, context.Canceled) {
					e.log().WithField("error", err).Warn("error while processing Docker stats output for container")
				} else {
					e.log().Debug("io.EOF encountered during stats decode, stopping polling...")
				}
				return nil
			}

			// Disable collection if the server is in an offline state and this process is still running.
			if e.st.Load() == environment.ProcessOfflineState {
				e.log().Debug("process in offline state while resource polling is still active; stopping poll")
				return nil
			}

			if !v.PreRead.IsZero() {
				uptime = uptime + v.Read.Sub(v.PreRead).Milliseconds()
			}

			st := environment.Stats{
				Uptime:      uptime,
				Memory:      calculateDockerMemory(v.MemoryStats),
				MemoryLimit: v.MemoryStats.Limit,
				CpuAbsolute: calculateDockerAbsoluteCpu(v.PreCPUStats, v.CPUStats),
				Network:     environment.NetworkStats{},
				DiskIO:      diskIO.sample(v.Read, v.BlkioStats.IoServiceBytesRecursive),
			}

			for _, nw := range v.Networks {
				st.Network.RxBytes += nw.RxBytes
				st.Network.TxBytes += nw.TxBytes
			}

			e.Events().Publish(environment.ResourceEvent, st)
		}
	}
}

type diskIOCounter struct {
	major, minor uint64
	op           string
}

type diskIOSampler struct {
	at       time.Time
	counters map[diskIOCounter]uint64
}

// Compare counters per device so a reset or device change cannot be hidden by
// activity elsewhere. Keep the baseline local to this Docker stats stream.
func (s *diskIOSampler) sample(at time.Time, entries []container.BlkioStatEntry) *environment.DiskIOStats {
	current := make(map[diskIOCounter]uint64, len(entries))
	var hasRead, hasWrite bool
	for _, entry := range entries {
		op := strings.ToLower(entry.Op)
		switch op {
		case "read":
			hasRead = true
		case "write":
			hasWrite = true
		default:
			continue
		}
		current[diskIOCounter{entry.Major, entry.Minor, op}] = entry.Value
	}

	if !hasRead || !hasWrite || at.IsZero() || !at.After(s.at) {
		*s = diskIOSampler{}
		return nil
	}

	previous := *s
	*s = diskIOSampler{at, current}
	if len(previous.counters) != len(current) {
		return nil
	}

	seconds := at.Sub(previous.at).Seconds()
	var rates environment.DiskIOStats
	for counter, value := range current {
		last, ok := previous.counters[counter]
		if !ok || value < last {
			return nil
		}
		rate := float64(value-last) / seconds
		if counter.op == "read" {
			rates.ReadBytesPerSecond += rate
		} else {
			rates.WriteBytesPerSecond += rate
		}
	}
	return &rates
}

// The "docker stats" CLI call does not return the same value as the [container.MemoryStats].Usage
// value which can be rather confusing to people trying to compare panel usage to
// their stats output.
//
// This math is from their CLI repository in order to show the same values to avoid people
// bothering me about it. It should also reflect a slightly more correct memory value anyways.
//
// @see https://github.com/docker/cli/blob/96e1d1d6/cli/command/container/stats_helpers.go#L227-L249
func calculateDockerMemory(stats container.MemoryStats) uint64 {
	if v, ok := stats.Stats["total_inactive_file"]; ok && v < stats.Usage {
		return stats.Usage - v
	}

	if v := stats.Stats["inactive_file"]; v < stats.Usage {
		return stats.Usage - v
	}

	return stats.Usage
}

// Calculates the absolute CPU usage used by the server process on the system, not constrained
// by the defined CPU limits on the container.
//
// @see https://github.com/docker/cli/blob/aa097cf1aa19099da70930460250797c8920b709/cli/command/container/stats_helpers.go#L166
func calculateDockerAbsoluteCpu(pStats container.CPUStats, stats container.CPUStats) float64 {
	// Calculate the change in CPU usage between the current and previous reading.
	cpuDelta := float64(stats.CPUUsage.TotalUsage) - float64(pStats.CPUUsage.TotalUsage)

	// Calculate the change for the entire system's CPU usage between current and previous reading.
	systemDelta := float64(stats.SystemUsage) - float64(pStats.SystemUsage)

	// Calculate the total number of CPU cores being used.
	cpus := float64(stats.OnlineCPUs)
	if cpus == 0.0 {
		cpus = float64(len(stats.CPUUsage.PercpuUsage))
	}

	percent := 0.0
	if systemDelta > 0.0 && cpuDelta > 0.0 {
		percent = (cpuDelta / systemDelta) * 100.0

		if cpus > 0 {
			percent *= cpus
		}
	}

	return math.Round(percent*1000) / 1000
}
