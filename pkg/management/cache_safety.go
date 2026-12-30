package management

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/tetsup/flexraid/pkg/metrics"
)

// CacheSafetyPolicy defines independent cache and host-memory entry/recovery thresholds.
type CacheSafetyPolicy struct {
	FlexRAIDCacheLimitBytes   uint64
	CacheHysteresisBytes      uint64
	HostMemoryMinimumBytes    uint64
	HostMemoryHysteresisBytes uint64
}

// DefaultCacheSafetyPolicy targets a GitHub-hosted Linux worker with 16 GiB RAM.
func DefaultCacheSafetyPolicy() CacheSafetyPolicy {
	return CacheSafetyPolicy{
		FlexRAIDCacheLimitBytes:   2 << 30,
		CacheHysteresisBytes:      256 << 20,
		HostMemoryMinimumBytes:    2 << 30,
		HostMemoryHysteresisBytes: 1 << 30,
	}
}

func (policy CacheSafetyPolicy) validate() error {
	if policy.FlexRAIDCacheLimitBytes == 0 || policy.CacheHysteresisBytes >= policy.FlexRAIDCacheLimitBytes {
		return fmt.Errorf("cache hysteresis must be smaller than a positive cache limit")
	}
	if policy.HostMemoryMinimumBytes > ^uint64(0)-policy.HostMemoryHysteresisBytes {
		return fmt.Errorf("host memory recovery threshold overflows uint64")
	}
	return nil
}

// CacheSafetyObservation is one immutable sample used by the Lifecycle reducer.
type CacheSafetyObservation struct {
	CacheUsageBytes          uint64
	HostMemoryAvailableBytes uint64
	LimitReached             bool
	LimitsRecovered          bool
}

func observeCacheSafety(policy CacheSafetyPolicy, cacheUsageBytes, hostMemoryAvailableBytes uint64) CacheSafetyObservation {
	return CacheSafetyObservation{
		CacheUsageBytes:          cacheUsageBytes,
		HostMemoryAvailableBytes: hostMemoryAvailableBytes,
		LimitReached: cacheUsageBytes >= policy.FlexRAIDCacheLimitBytes ||
			hostMemoryAvailableBytes <= policy.HostMemoryMinimumBytes,
		LimitsRecovered: cacheUsageBytes <= policy.FlexRAIDCacheLimitBytes-policy.CacheHysteresisBytes &&
			hostMemoryAvailableBytes >= policy.HostMemoryMinimumBytes+policy.HostMemoryHysteresisBytes,
	}
}

func readHostMemoryAvailableBytes() (uint64, error) {
	file, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0, fmt.Errorf("open host memory information: %w", err)
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 3 || fields[0] != "MemAvailable:" || fields[2] != "kB" {
			continue
		}
		kib, parseErr := strconv.ParseUint(fields[1], 10, 64)
		if parseErr != nil || kib > ^uint64(0)/1024 {
			return 0, fmt.Errorf("invalid MemAvailable value %q", fields[1])
		}
		return kib * 1024, nil
	}
	if err := scanner.Err(); err != nil {
		return 0, fmt.Errorf("read host memory information: %w", err)
	}
	return 0, fmt.Errorf("MemAvailable is missing from /proc/meminfo")
}

func (layer *Management) observeCacheSafety(ctx context.Context) (CacheSafetyObservation, error) {
	if ctx == nil {
		return CacheSafetyObservation{}, fmt.Errorf("cache safety observation context is required")
	}
	layer.stateMu.RLock()
	hasRuntime := layer.orchestration != nil || layer.distribution != nil
	layer.stateMu.RUnlock()
	if !hasRuntime {
		return CacheSafetyObservation{LimitsRecovered: true}, nil
	}
	if layer.metricsQueue == nil {
		return CacheSafetyObservation{}, fmt.Errorf("Metrics reducer is not initialized")
	}
	snapshot, err := layer.metricsQueue.GetMetrics(metrics.MetricsQuery{Context: ctx, Command: metrics.MetricsCommandRuntime})
	if err != nil {
		return CacheSafetyObservation{}, err
	}
	cacheBytes := snapshot.Runtime.StripeCacheDataBytes
	if ^uint64(0)-cacheBytes < snapshot.DistributionAggregate.Cache.CachedChunkBytes {
		cacheBytes = ^uint64(0)
	} else {
		cacheBytes += snapshot.DistributionAggregate.Cache.CachedChunkBytes
	}
	availableBytes, err := readHostMemoryAvailableBytes()
	if err != nil {
		return CacheSafetyObservation{}, err
	}
	return observeCacheSafety(layer.cacheSafetyPolicy, cacheBytes, availableBytes), nil
}
