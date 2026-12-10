package diskusage

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// Breakdown is a best-effort, point-in-time scan of one node's data directory.
// Allocated bytes are st_blocks * 512, attributed once per inode. Filesystem
// metadata, open unlinked files, snapshots, and shared copy-on-write extents
// cannot be reconciled exactly by a directory scan.
type Breakdown struct {
	NodeID                  uint64
	DataDir                 string
	Complete                bool
	Categories              map[string]uint64
	ScannedAllocatedBytes   uint64
	SharedInodes            uint64
	ReadIndexOutsideDataDir bool
	Errors                  []string
}

func (b Breakdown) CategoryBytes(name string) uint64 { return b.Categories[name] }

func (b Breakdown) SumCategories() uint64 {
	var sum uint64
	for _, bytes := range b.Categories {
		sum += bytes
	}

	return sum
}

type inodeKey struct {
	device any
	number uint64
}
type inodeValue struct {
	category string
	bytes    uint64
}

const maxBreakdownEntries = 100000
const maxBreakdownErrors = 20

// CollectBreakdown classifies local data-volume entries. readIndexDir may be
// outside dataDir; only entries under dataDir belong in this report.
func CollectBreakdown(ctx context.Context, dataDir, readIndexDir string, nodeID uint64) Breakdown {
	return collectBreakdown(ctx, dataDir, readIndexDir, nodeID, maxBreakdownEntries)
}

func collectBreakdown(ctx context.Context, dataDir, readIndexDir string, nodeID uint64, maxEntries int) Breakdown {
	b := Breakdown{NodeID: nodeID, DataDir: dataDir, Complete: true, Categories: map[string]uint64{
		"primarySst": 0, "primaryWal": 0, "primaryOther": 0,
		"secondaryReadIndex": 0, "secondaryUsage": 0,
		"primaryCheckpoints": 0, "queryCheckpoints": 0,
		"temporary": 0, "other": 0,
	}}
	addError := func(message string) {
		b.Complete = false
		if len(b.Errors) < maxBreakdownErrors {
			b.Errors = append(b.Errors, message)
		} else if len(b.Errors) == maxBreakdownErrors {
			b.Errors = append(b.Errors, "additional scan errors omitted")
		}
	}
	resolvedRoot, err := filepath.EvalSymlinks(dataDir)
	if err != nil {
		addError(fmt.Sprintf("%s: %v", dataDir, err))

		return b
	}
	seen := make(map[inodeKey]inodeValue)
	shared := make(map[inodeKey]struct{})
	readRel := "read-indexes"
	if readIndexDir != "" {
		resolvedReadIndex, resolveErr := filepath.EvalSymlinks(readIndexDir)
		if resolveErr != nil {
			addError(fmt.Sprintf("read index %s: %v", readIndexDir, resolveErr))
			readRel = ""
		} else {
			readRel, err = filepath.Rel(resolvedRoot, resolvedReadIndex)
			if err != nil || !filepath.IsLocal(readRel) || readRel == "." {
				b.ReadIndexOutsideDataDir = true
				readRel = ""
			}
		}
	}
	entryCount := 0
	var walk func(string) error
	walk = func(path string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		entryCount++
		if entryCount > maxEntries {
			return fmt.Errorf("scan exceeded %d entries", maxEntries)
		}
		info, err := os.Lstat(path) // Do not follow links outside the data directory.
		if err != nil {
			addError(fmt.Sprintf("%s: %v", path, err))

			return nil
		}
		stat, ok := info.Sys().(*syscall.Stat_t)
		if !ok || stat.Blocks < 0 {
			addError(path + ": allocated blocks unavailable")

			return nil
		}
		rel, err := filepath.Rel(resolvedRoot, path)
		if err != nil {
			addError(fmt.Sprintf("%s: %v", path, err))

			return nil
		}
		category := breakdownCategory(rel, readRel)
		key := inodeKey{stat.Dev, stat.Ino}
		bytes := uint64(stat.Blocks) * 512 // #nosec G115 -- negative values are rejected above.
		if previous, exists := seen[key]; exists {
			if _, counted := shared[key]; !counted {
				b.SharedInodes++
				shared[key] = struct{}{}
			}
			if categoryPriority(category) < categoryPriority(previous.category) {
				b.Categories[previous.category] -= previous.bytes
				b.Categories[category] += previous.bytes
				seen[key] = inodeValue{category, previous.bytes}
			}
		} else {
			seen[key] = inodeValue{category, bytes}
			b.Categories[category] += bytes
			b.ScannedAllocatedBytes += bytes
		}
		if !info.IsDir() {
			return nil
		}
		// #nosec G304 -- path is the configured data directory or a child returned by ReadDir; this scan only reads metadata.
		dir, err := os.Open(path)
		if err != nil {
			addError(fmt.Sprintf("%s: %v", path, err))

			return nil
		}
		defer func() {
			if err := dir.Close(); err != nil {
				addError(fmt.Sprintf("%s: %v", path, err))
			}
		}()
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			batchSize := min(256, maxEntries-entryCount+1)
			entries, readErr := dir.ReadDir(batchSize)
			for _, entry := range entries {
				if err := walk(filepath.Join(path, entry.Name())); err != nil {
					return err
				}
			}
			if readErr == io.EOF {
				return nil
			}
			if readErr != nil {
				addError(fmt.Sprintf("%s: %v", path, readErr))

				return nil
			}
		}
	}
	err = walk(resolvedRoot)
	if err != nil {
		addError(err.Error())
	}

	return b
}

func breakdownCategory(rel, readRel string) string {
	if readRel != "" && (rel == readRel || strings.HasPrefix(rel, readRel+string(os.PathSeparator))) {
		return "secondaryReadIndex"
	}
	parts := strings.Split(rel, string(os.PathSeparator))
	switch parts[0] {
	case "live":
		switch filepath.Ext(rel) {
		case ".sst":
			return "primarySst"
		case ".log":
			return "primaryWal"
		default:
			return "primaryOther"
		}
	case "usage":
		return "secondaryUsage"
	case "checkpoints":
		return "primaryCheckpoints"
	case "query-checkpoints":
		return "queryCheckpoints"
	case "tmp", "incoming-checkpoint", "restore-staging", "live.staging", "live.discard":
		return "temporary"
	default:
		return "other"
	}
}

func categoryPriority(category string) int {
	switch category {
	case "primarySst", "primaryWal", "primaryOther", "secondaryReadIndex", "secondaryUsage":
		return 0
	case "primaryCheckpoints", "queryCheckpoints":
		return 1
	case "temporary":
		return 2
	default:
		return 3
	}
}
