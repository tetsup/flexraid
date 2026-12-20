package benchmark

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"time"
)

const (
	filesystemEnduranceDepth        = 4
	filesystemEnduranceFanout       = 4
	filesystemEnduranceFilesPerLeaf = 2
	filesystemEnduranceLinkAliases  = 2
	filesystemEnduranceFileBytes    = 64 << 10
	filesystemEnduranceUpdateCount  = 16
)

// runFilesystemEnduranceWorkload repeatedly stresses Namespace and physical
// data lifecycles through the mounted filesystem. A new cycle starts as soon
// as the previous trees have been logically removed; it deliberately does not
// wait for background physical Cleanup between cycles.
func runFilesystemEnduranceWorkload(root string, duration time.Duration, seed int64, recorder *enduranceRecorder, counters *enduranceCounters, checkPhysical func() (bool, error), evictCache func() error, checkMemory func() error) error {
	rng := rand.New(rand.NewSource(seed))
	deadline := time.Now().Add(duration)
	cycle := uint64(0)
	for time.Now().Before(deadline) {
		cycle++
		started := time.Now()
		cycleRoot := filepath.Join(root, fmt.Sprintf("filesystem-cycle-%08d", cycle))
		if err := os.Mkdir(cycleRoot, 0755); err != nil {
			return fmt.Errorf("create cycle %d root: %w", cycle, err)
		}
		original := filepath.Join(cycleRoot, "original")
		if err := buildFilesystemEnduranceTree(original, rng, counters); err != nil {
			return fmt.Errorf("build cycle %d tree: %w", cycle, err)
		}

		copyOne := filepath.Join(cycleRoot, "copy-one")
		if err := copyFilesystemTree(original, copyOne); err != nil {
			return fmt.Errorf("cp -r cycle %d copy-one: %w", cycle, err)
		}
		copyTwo := filepath.Join(cycleRoot, "copy-two")
		if err := copyFilesystemTree(copyOne, copyTwo); err != nil {
			return fmt.Errorf("cp -r cycle %d copy-two: %w", cycle, err)
		}
		copiedFiles := uint64(filesystemEnduranceFanout * filesystemEnduranceFanout * filesystemEnduranceFanout * filesystemEnduranceFanout * filesystemEnduranceFilesPerLeaf * (1 + filesystemEnduranceLinkAliases) * 2)
		counters.copiedFiles.Add(copiedFiles)
		counters.directories.Add(2 * 341)
		counters.filesystemBytes.Add(int64(copiedFiles) * filesystemEnduranceFileBytes)

		if err := updateFilesystemEnduranceTree(copyOne, rng, counters); err != nil {
			return fmt.Errorf("update cycle %d copy-one: %w", cycle, err)
		}
		if err := updateFilesystemEnduranceTree(copyTwo, rng, counters); err != nil {
			return fmt.Errorf("update cycle %d copy-two: %w", cycle, err)
		}

		// Remove one subtree first, then remove the remaining trees. This
		// exercises partial recursive deletion as well as whole-tree rm -rf.
		partial := filepath.Join(copyOne, "dir-0")
		if err := os.RemoveAll(partial); err != nil {
			return fmt.Errorf("remove cycle %d partial subtree: %w", cycle, err)
		}
		for _, path := range []string{original, copyOne, copyTwo} {
			if err := os.RemoveAll(path); err != nil {
				return fmt.Errorf("rm -rf cycle %d %s: %w", cycle, path, err)
			}
		}
		if err := os.Remove(cycleRoot); err != nil {
			return fmt.Errorf("remove cycle %d root: %w", cycle, err)
		}
		counters.filesystemCycles.Add(1)
		if err := recorder.Record(enduranceOperation{UnixTimeNS: time.Now().UnixNano(), StartedNS: started.UnixNano(), EndedNS: time.Now().UnixNano(), Phase: "filesystem-endurance", Operation: "filesystem-cycle", FileID: cycle, DurationNS: time.Since(started).Nanoseconds(), Status: "completed"}); err != nil {
			return err
		}
		if evictCache != nil {
			if err := evictCache(); err != nil {
				return fmt.Errorf("cache eviction after cycle %d: %w", cycle, err)
			}
		}
		if checkPhysical != nil {
			reached, err := checkPhysical()
			if err != nil {
				return fmt.Errorf("physical usage after cycle %d: %w", cycle, err)
			}
			if reached {
				return errors.New("physical storage limit reached")
			}
		}
		if checkMemory != nil {
			if err := checkMemory(); err != nil {
				return err
			}
		}
	}
	return nil
}

func buildFilesystemEnduranceTree(root string, rng *rand.Rand, counters *enduranceCounters) error {
	var build func(string, int) error
	build = func(directory string, depth int) error {
		if err := os.Mkdir(directory, 0755); err != nil {
			return err
		}
		counters.directories.Add(1)
		if depth == 0 {
			for fileIndex := 0; fileIndex < filesystemEnduranceFilesPerLeaf; fileIndex++ {
				path := filepath.Join(directory, fmt.Sprintf("file-%02d.bin", fileIndex))
				payload := make([]byte, filesystemEnduranceFileBytes)
				if _, err := rng.Read(payload); err != nil {
					return err
				}
				file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
				if err != nil {
					return err
				}
				_, writeErr := file.Write(payload)
				if writeErr == nil {
					writeErr = file.Sync()
				}
				closeErr := file.Close()
				if err := errors.Join(writeErr, closeErr); err != nil {
					return err
				}
				counters.filesystemBytes.Add(int64(len(payload)))
				for alias := 0; alias < filesystemEnduranceLinkAliases; alias++ {
					link := filepath.Join(directory, fmt.Sprintf("file-%02d-link-%02d.bin", fileIndex, alias))
					if err := os.Link(path, link); err != nil {
						return err
					}
					counters.hardLinks.Add(1)
				}
			}
			return nil
		}
		for child := 0; child < filesystemEnduranceFanout; child++ {
			if err := build(filepath.Join(directory, fmt.Sprintf("dir-%d", child)), depth-1); err != nil {
				return err
			}
		}
		return nil
	}
	return build(root, filesystemEnduranceDepth)
}

func copyFilesystemTree(source, destination string) error {
	command := exec.Command("cp", "-r", source, destination)
	if output, err := command.CombinedOutput(); err != nil {
		return fmt.Errorf("%w: %s", err, output)
	}
	return nil
}

func updateFilesystemEnduranceTree(root string, rng *rand.Rand, counters *enduranceCounters) error {
	var files []string
	if err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() {
			files = append(files, path)
		}
		return nil
	}); err != nil {
		return err
	}
	for update := 0; update < filesystemEnduranceUpdateCount && len(files) > 0; update++ {
		path := files[rng.Intn(len(files))]
		payload := make([]byte, filesystemEnduranceFileBytes)
		if _, err := rng.Read(payload); err != nil {
			return err
		}
		file, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0)
		if err != nil {
			return err
		}
		_, writeErr := file.Write(payload)
		if writeErr == nil {
			writeErr = file.Sync()
		}
		closeErr := file.Close()
		if err := errors.Join(writeErr, closeErr); err != nil {
			return err
		}
		counters.filesystemBytes.Add(int64(len(payload)))
		counters.written.Add(1)
	}
	return nil
}
