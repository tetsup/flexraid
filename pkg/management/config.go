package management

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/tetsup/flexraid/pkg/shared/config"
)

// Config is the startup configuration owned and loaded by Management.
type Config struct {
	Disks                []DriveConfig
	Mountpoint           string
	GRPCSocketPath       string
	DisableCleanupWorker bool
	CacheSafetyPolicy    *CacheSafetyPolicy
}

// LoadConfig reads and validates the structural contents of the Management configuration.
func LoadConfig(path string) (Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return Config{}, fmt.Errorf("open %q: %w", path, err)
	}
	defer file.Close()

	var result Config
	grpcEnabled := true
	inDisks := false
	var current *DriveConfig
	scanner := bufio.NewScanner(file)
	for lineNo := 1; scanner.Scan(); lineNo++ {
		raw := scanner.Text()
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		indent := len(raw) - len(strings.TrimLeft(raw, " \t"))
		if indent == 0 && line == "disks:" {
			if inDisks || len(result.Disks) > 0 {
				return Config{}, fmt.Errorf("line %d: duplicate disks key", lineNo)
			}
			inDisks = true
			current = nil
			continue
		}
		if inDisks && indent >= 2 && strings.HasPrefix(line, "- root:") {
			if current != nil {
				result.Disks = append(result.Disks, *current)
			}
			current = &DriveConfig{Root: unquoteConfig(strings.TrimSpace(strings.TrimPrefix(line, "- root:")))}
			if current.Root == "" {
				return Config{}, fmt.Errorf("line %d: empty disk root", lineNo)
			}
			continue
		}
		if inDisks && indent >= 4 && current != nil {
			switch {
			case strings.HasPrefix(line, "mountpoint:"):
				if current.Mountpoint != "" {
					return Config{}, fmt.Errorf("line %d: duplicate disk mountpoint", lineNo)
				}
				current.Mountpoint = unquoteConfig(strings.TrimSpace(strings.TrimPrefix(line, "mountpoint:")))
			case strings.HasPrefix(line, "wwn:"):
				if current.WWN != "" {
					return Config{}, fmt.Errorf("line %d: duplicate disk WWN", lineNo)
				}
				current.WWN = unquoteConfig(strings.TrimSpace(strings.TrimPrefix(line, "wwn:")))
			case strings.HasPrefix(line, "cleanup_delete_deprecated_versions_allowed:"):
				value, err := strconv.ParseBool(unquoteConfig(strings.TrimSpace(strings.TrimPrefix(line, "cleanup_delete_deprecated_versions_allowed:"))))
				if err != nil {
					return Config{}, fmt.Errorf("line %d: invalid cleanup_delete_deprecated_versions_allowed: %w", lineNo, err)
				}
				current.CleanupDeleteDeprecatedVersionsAllowed = value
			case strings.HasPrefix(line, "cleanup_delete_logical_objects_allowed:"):
				value, err := strconv.ParseBool(unquoteConfig(strings.TrimSpace(strings.TrimPrefix(line, "cleanup_delete_logical_objects_allowed:"))))
				if err != nil {
					return Config{}, fmt.Errorf("line %d: invalid cleanup_delete_logical_objects_allowed: %w", lineNo, err)
				}
				current.CleanupDeleteLogicalObjectsAllowed = value
			case strings.HasPrefix(line, "cleanup_preserve_abnormal_data_allowed:"):
				value, err := strconv.ParseBool(unquoteConfig(strings.TrimSpace(strings.TrimPrefix(line, "cleanup_preserve_abnormal_data_allowed:"))))
				if err != nil {
					return Config{}, fmt.Errorf("line %d: invalid cleanup_preserve_abnormal_data_allowed: %w", lineNo, err)
				}
				current.CleanupPreserveAbnormalDataAllowed = value
			default:
				return Config{}, fmt.Errorf("line %d: unsupported disk entry %q", lineNo, line)
			}
			continue
		}
		if indent == 0 && strings.HasPrefix(line, "mountpoint:") {
			if result.Mountpoint != "" {
				return Config{}, fmt.Errorf("line %d: duplicate mountpoint key", lineNo)
			}
			if current != nil {
				result.Disks = append(result.Disks, *current)
				current = nil
			}
			inDisks = false
			result.Mountpoint = unquoteConfig(strings.TrimSpace(strings.TrimPrefix(line, "mountpoint:")))
			continue
		}
		if indent == 0 && strings.HasPrefix(line, "disable_cleanup_worker:") {
			value, err := strconv.ParseBool(unquoteConfig(strings.TrimSpace(strings.TrimPrefix(line, "disable_cleanup_worker:"))))
			if err != nil {
				return Config{}, fmt.Errorf("line %d: invalid disable_cleanup_worker: %w", lineNo, err)
			}
			result.DisableCleanupWorker = value
			continue
		}
		if indent == 0 && (strings.HasPrefix(line, "flexraid_cache_limit_bytes:") ||
			strings.HasPrefix(line, "cache_hysteresis_bytes:") ||
			strings.HasPrefix(line, "host_memory_minimum_bytes:") ||
			strings.HasPrefix(line, "host_memory_hysteresis_bytes:")) {
			if result.CacheSafetyPolicy == nil {
				policy := DefaultCacheSafetyPolicy()
				result.CacheSafetyPolicy = &policy
			}
			key, rawValue, _ := strings.Cut(line, ":")
			value, err := strconv.ParseUint(strings.TrimSpace(unquoteConfig(strings.TrimSpace(rawValue))), 10, 64)
			if err != nil {
				return Config{}, fmt.Errorf("line %d: invalid %s: %w", lineNo, key, err)
			}
			switch key {
			case "flexraid_cache_limit_bytes":
				result.CacheSafetyPolicy.FlexRAIDCacheLimitBytes = value
			case "cache_hysteresis_bytes":
				result.CacheSafetyPolicy.CacheHysteresisBytes = value
			case "host_memory_minimum_bytes":
				result.CacheSafetyPolicy.HostMemoryMinimumBytes = value
			case "host_memory_hysteresis_bytes":
				result.CacheSafetyPolicy.HostMemoryHysteresisBytes = value
			}
			continue
		}
		if indent == 0 && strings.HasPrefix(line, "grpc_enabled:") {
			value, err := strconv.ParseBool(unquoteConfig(strings.TrimSpace(strings.TrimPrefix(line, "grpc_enabled:"))))
			if err != nil {
				return Config{}, fmt.Errorf("line %d: invalid grpc_enabled: %w", lineNo, err)
			}
			grpcEnabled = value
			continue
		}
		if indent == 0 && strings.HasPrefix(line, "grpc_socket_path:") {
			if result.GRPCSocketPath != "" {
				return Config{}, fmt.Errorf("line %d: duplicate grpc_socket_path key", lineNo)
			}
			if current != nil {
				result.Disks = append(result.Disks, *current)
				current = nil
			}
			inDisks = false
			result.GRPCSocketPath = unquoteConfig(strings.TrimSpace(strings.TrimPrefix(line, "grpc_socket_path:")))
			if result.GRPCSocketPath == "" {
				return Config{}, fmt.Errorf("line %d: empty grpc_socket_path", lineNo)
			}
			continue
		}
		return Config{}, fmt.Errorf("line %d: unsupported YAML entry %q", lineNo, line)
	}
	if err := scanner.Err(); err != nil {
		return Config{}, fmt.Errorf("read %q: %w", path, err)
	}
	if current != nil {
		result.Disks = append(result.Disks, *current)
	}
	if len(result.Disks) < config.DefaultDiskCount {
		return Config{}, fmt.Errorf("got %d disks; want at least %d", len(result.Disks), config.DefaultDiskCount)
	}
	if result.Mountpoint == "" {
		return Config{}, fmt.Errorf("mountpoint is required")
	}
	if _, err := validateDriveConfig(result.Disks); err != nil {
		return Config{}, err
	}
	for index, disk := range result.Disks {
		if disk.Root == result.Mountpoint || disk.Mountpoint == result.Mountpoint {
			return Config{}, fmt.Errorf("filesystem mountpoint must not equal disk %d root or physical mountpoint", index+1)
		}
	}
	if result.GRPCSocketPath == "" {
		return Config{}, fmt.Errorf("grpc_socket_path is required")
	}
	if result.CacheSafetyPolicy != nil {
		if err := result.CacheSafetyPolicy.validate(); err != nil {
			return Config{}, fmt.Errorf("invalid cache safety policy: %w", err)
		}
	}
	if !grpcEnabled {
		result.GRPCSocketPath = ""
	}
	return result, nil
}

func unquoteConfig(value string) string {
	if len(value) >= 2 && ((value[0] == '"' && value[len(value)-1] == '"') ||
		(value[0] == '\'' && value[len(value)-1] == '\'')) {
		return value[1 : len(value)-1]
	}
	return value
}
