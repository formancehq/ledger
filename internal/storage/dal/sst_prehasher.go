package dal

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/cockroachdb/pebble/v2"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

// sstPrehasher computes digests of completed Pebble tables between backups.
// It is only enabled after this store prepares a backup. A missed event, full
// queue, read error, or copied checkpoint simply falls back to backup-time
// hashing; this index is never required for correctness or restore.
type sstPrehasher struct {
	mu      sync.Mutex
	worker  sync.WaitGroup
	hash    func(string) (sstDigest, error)
	liveDir string
	logger  logging.Logger
	enabled bool
	closed  bool
	backups int
	next    uint64
	jobs    map[int][]sstHashTask
	current map[string]uint64
	digests map[string]sstDigest
	pending int
	queue   []sstHashTask
	running bool
}

type sstHashTask struct {
	path  string
	name  string
	token uint64
}

type sstDigest struct {
	info os.FileInfo
	hash string
}

const maxQueuedSSTHashes = 64

func newSSTPrehasher(liveDir string, logger logging.Logger) *sstPrehasher {
	return &sstPrehasher{
		liveDir: filepath.Clean(liveDir),
		hash:    hashCompletedSST,
		logger:  logger,
		jobs:    make(map[int][]sstHashTask),
		current: make(map[string]uint64),
		digests: make(map[string]sstDigest),
	}
}

func (p *sstPrehasher) beginBackup() {
	p.mu.Lock()
	if !p.closed {
		p.backups++
	}
	p.mu.Unlock()
}

func (p *sstPrehasher) endBackup() {
	p.mu.Lock()
	if !p.closed && p.backups > 0 {
		p.backups--
		if p.backups == 0 {
			p.enabled = true
		}
	}
	p.mu.Unlock()
}

func (p *sstPrehasher) reset() {
	p.mu.Lock()
	p.next++ // Invalidate a worker already reading an SST from the old live/.
	p.jobs = make(map[int][]sstHashTask)
	p.pending = 0
	p.current = make(map[string]uint64)
	p.digests = make(map[string]sstDigest)
	p.queue = nil
	p.mu.Unlock()
}

func (p *sstPrehasher) close() {
	p.mu.Lock()
	p.closed = true
	p.enabled = false
	p.jobs = nil
	p.pending = 0
	p.current = nil
	p.digests = nil
	p.queue = nil
	p.mu.Unlock()

	// finished registers workers under mu and cannot start another after closed.
	p.worker.Wait()
}

// lookup requires physical identity with the checkpoint SST. Pebble normally
// hard-links SSTs into checkpoints; a filesystem that copies them instead will
// use the ordinary hash path. This also rejects a replaced same-name/size SST.
func (p *sstPrehasher) lookup(name string, checkpointInfo os.FileInfo) (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return "", false
	}
	digest, ok := p.digests[name]
	if !ok || digest.info.Size() != checkpointInfo.Size() ||
		!digest.info.ModTime().Equal(checkpointInfo.ModTime()) ||
		!os.SameFile(digest.info, checkpointInfo) {
		return "", false
	}

	return digest.hash, true
}

func (p *sstPrehasher) tablePath(path string) (string, bool) {
	path = filepath.Clean(path)
	if filepath.Dir(path) != p.liveDir || filepath.Ext(path) != ".sst" {
		return "", false
	}

	return filepath.Base(path), true
}

func (p *sstPrehasher) created(info pebble.TableCreateInfo) {
	name, ok := p.tablePath(info.Path)
	if !ok {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.enabled || p.closed || p.backups > 0 {
		return
	}
	p.next++
	p.current[name] = p.next
	delete(p.digests, name)
	if p.pending+len(p.queue) >= maxQueuedSSTHashes {
		return // The next backup hashes this SST if it still needs it.
	}
	p.jobs[info.JobID] = append(p.jobs[info.JobID], sstHashTask{path: info.Path, name: name, token: p.next})
	p.pending++
}

func (p *sstPrehasher) deleted(info pebble.TableDeleteInfo) {
	name, ok := p.tablePath(info.Path)
	if !ok {
		return
	}
	p.mu.Lock()
	delete(p.current, name)
	delete(p.digests, name)
	p.mu.Unlock()
}

func (p *sstPrehasher) finished(jobID int, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	tasks := p.jobs[jobID]
	delete(p.jobs, jobID)
	p.pending -= len(tasks)
	if err != nil || p.closed || p.backups > 0 {
		return
	}
	for _, task := range tasks {
		if len(p.queue) == maxQueuedSSTHashes {
			break // A later backup hashes this SST if it still needs it.
		}
		p.queue = append(p.queue, task)
	}
	if len(p.queue) > 0 && !p.running {
		p.running = true
		p.worker.Go(p.run)
	}
}

func (p *sstPrehasher) run() {
	for {
		p.mu.Lock()
		if p.closed || len(p.queue) == 0 {
			p.running = false
			p.mu.Unlock()

			return
		}
		task := p.queue[0]
		p.queue[0] = sstHashTask{}
		p.queue = p.queue[1:]
		valid := p.current[task.name] == task.token
		p.mu.Unlock()
		if !valid {
			continue
		}
		started := time.Now()
		digest, err := p.hash(task.path)
		p.mu.Lock()
		if !p.closed {
			if err != nil {
				p.logger.WithField("sst", task.name).Debugf("SST prehash skipped: %v", err)
			} else {
				p.logger.WithFields(map[string]any{
					"sst": task.name, "bytesHashed": digest.info.Size(),
					"durationMs": time.Since(started).Milliseconds(),
				}).Infof("SST prehash completed")
				if p.current[task.name] == task.token {
					p.digests[task.name] = digest
				}
			}
		}
		p.mu.Unlock()
	}
}

func hashCompletedSST(path string) (sstDigest, error) {
	f, err := os.Open(path) // #nosec G304 -- Pebble supplies a path inside the configured live directory.
	if err != nil {
		return sstDigest{}, err
	}
	defer func() { _ = f.Close() }()
	before, err := f.Stat()
	if err != nil {
		return sstDigest{}, err
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return sstDigest{}, err
	}
	after, err := f.Stat()
	if err != nil {
		return sstDigest{}, err
	}
	if before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) || !os.SameFile(before, after) {
		return sstDigest{}, os.ErrInvalid
	}

	return sstDigest{info: after, hash: hex.EncodeToString(h.Sum(nil))}, nil
}

func (p *sstPrehasher) listener() *pebble.EventListener {
	return &pebble.EventListener{
		TableCreated: p.created,
		TableDeleted: p.deleted,
		FlushEnd: func(info pebble.FlushInfo) {
			p.finished(info.JobID, info.Err)
		},
		CompactionEnd: func(info pebble.CompactionInfo) {
			p.finished(info.JobID, info.Err)
		},
		TableIngested: func(info pebble.TableIngestInfo) {
			p.finished(info.JobID, info.Err)
		},
	}
}
