package backup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	backupinfra "github.com/formancehq/ledger/v3/internal/infra/backup"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

const (
	remotePollInterval      = time.Second
	remoteHeartbeatInterval = 5 * time.Second
	remoteLeaseTimeout      = 45 * time.Second
)

var errInvalidRemoteResult = errors.New("remote backup result is invalid")

// BackupJobState is the read-only Raft-applied view used by both coordinator
// and follower worker. It never participates in deterministic FSM apply.
type BackupJobState interface {
	ActiveByDestination(*raftcmdpb.BackupDestination) *raftcmdpb.BackupJob
	ForEachActive(func(*raftcmdpb.BackupJob))
	StatusByStartIndex(uint64) *raftcmdpb.BackupJob
}

type remoteResult struct {
	Token            ExecutorLease         `json:"token"`
	Manifest         *backupinfra.Manifest `json:"manifest,omitempty"`
	ManifestKey      string                `json:"manifestKey,omitempty"`
	ManifestSHA256   []byte                `json:"manifestSha256,omitempty"`
	ManifestSize     int64                 `json:"manifestSize,omitempty"`
	Result           *backupinfra.Result   `json:"result,omitempty"`
	StoreIncarnation string                `json:"storeIncarnation,omitempty"`
	Error            string                `json:"error,omitempty"`
}

func remoteObjectKey(bucketID string, token ExecutorLease, suffix string) string {
	return fmt.Sprintf("%s/remote-jobs/%016x-%016x-%016x.%s", bucketID, token.JobID, token.StartIndex, token.ExecutorNode, suffix)
}

// readRemoteResultReference validates the small rendezvous object without
// fetching the prepared manifest, so the coordinator can take over the lease
// before a potentially slow download.
func readRemoteResultReference(ctx context.Context, storage backupinfra.Storage, bucketID string, token ExecutorLease) (*remoteResult, error) {
	reader, err := storage.GetFile(ctx, remoteObjectKey(bucketID, token, "result.json"))
	if errors.Is(err, backupinfra.ErrFileNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = reader.Close() }()
	data, err := io.ReadAll(io.LimitReader(reader, (64<<20)+1))
	if err != nil {
		return nil, fmt.Errorf("read remote result body: %w", err)
	}
	if len(data) > 64<<20 {
		return nil, fmt.Errorf("%w: result exceeds 64 MiB", errInvalidRemoteResult)
	}
	var result remoteResult
	if err := json.NewDecoder(bytes.NewReader(data)).Decode(&result); err != nil {
		return nil, fmt.Errorf("%w: decode: %w", errInvalidRemoteResult, err)
	}
	if result.Token != token {
		return nil, fmt.Errorf("%w: wrong Raft generation", errInvalidRemoteResult)
	}
	if result.ManifestKey != "" || len(result.ManifestSHA256) != 0 || result.ManifestSize != 0 {
		if err := preparedManifestIdentity(bucketID, result.ManifestKey, result.ManifestSHA256, result.ManifestSize); err != nil {
			return nil, fmt.Errorf("%w: %w", errInvalidRemoteResult, err)
		}
	}

	return &result, nil
}

// loadRemoteManifest runs under the coordinator's liveness marker for remote
// jobs; the local path calls it without a remote lease.
func loadRemoteManifest(ctx context.Context, storage backupinfra.Storage, bucketID string, result *remoteResult) error {
	if result.ManifestKey != "" {
		manifestData, err := readPreparedManifest(ctx, storage, bucketID, result.ManifestKey, result.ManifestSHA256, result.ManifestSize)
		if err != nil {
			if errors.Is(err, errInvalidPreparedManifest) {
				return fmt.Errorf("%w: %w", errInvalidRemoteResult, err)
			}

			return err
		}
		result.Manifest, err = backupinfra.DecodeManifest(manifestData)
		if err != nil {
			return fmt.Errorf("%w: decode prepared manifest: %w", errInvalidRemoteResult, err)
		}
	}

	return nil
}

// retryRemoteManifest runs only after the coordinator takes ownership of the
// completed remote lease. A transient object-store read must not discard a
// valid result, while invalid references and bytes fail immediately.
func retryRemoteManifest(ctx context.Context, storage backupinfra.Storage, bucketID string, result *remoteResult) error {
	err := loadRemoteManifest(ctx, storage, bucketID, result)
	if err == nil || errors.Is(err, errInvalidRemoteResult) {
		return err
	}
	// The first read may legitimately stream a large manifest for longer than
	// the remote lease. The coordinator owns the job now, so bound only the
	// retry window after a transient failure.
	retryCtx, cancel := context.WithTimeout(ctx, remoteLeaseTimeout)
	defer cancel()
	ticker := time.NewTicker(remotePollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-retryCtx.Done():
			return fmt.Errorf("prepared manifest remained unreadable: %w (last read: %w)", retryCtx.Err(), err)
		case <-ticker.C:
		}
		err = loadRemoteManifest(retryCtx, storage, bucketID, result)
		if err == nil || errors.Is(err, errInvalidRemoteResult) {
			return err
		}
	}
}

func readRemoteResult(ctx context.Context, storage backupinfra.Storage, bucketID string, token ExecutorLease) (*remoteResult, error) {
	result, err := readRemoteResultReference(ctx, storage, bucketID, token)
	if err != nil || result == nil {
		return result, err
	}
	if err := loadRemoteManifest(ctx, storage, bucketID, result); err != nil {
		return nil, err
	}

	return result, nil
}

func writeRemoteResult(ctx context.Context, storage backupinfra.Storage, bucketID string, result remoteResult) error {
	if result.Manifest != nil {
		result.Manifest.ExecutorNodeID = result.Token.ExecutorNode
		manifestData, err := json.Marshal(result.Manifest)
		if err != nil {
			return fmt.Errorf("marshal prepared manifest: %w", err)
		}
		result.ManifestKey, result.ManifestSHA256, result.ManifestSize, err = storePreparedManifest(ctx, storage, bucketID, manifestData)
		if err != nil {
			return err
		}
		// The rendezvous object stays small even when the SST inventory grows.
		result.Manifest = nil
	}
	data, err := json.Marshal(result)
	if err != nil {
		return err
	}

	return storage.PutFile(ctx, remoteObjectKey(bucketID, result.Token, "result.json"), bytes.NewReader(data), int64(len(data)))
}

func writeHeartbeat(ctx context.Context, storage backupinfra.Storage, bucketID string, token ExecutorLease, sequence uint64) error {
	data := []byte(strconv.FormatUint(sequence, 10))

	return storage.PutFile(ctx, remoteObjectKey(bucketID, token, "heartbeat"), bytes.NewReader(data), int64(len(data)))
}

func (o *Orchestrator) awaitRemote(ctx context.Context, storage backupinfra.Storage, bucketID string, token ExecutorLease) (*remoteResult, error) {
	versioned := storage.(backupinfra.ConditionalManifestStorage)
	ticker := time.NewTicker(remotePollInterval)
	defer ticker.Stop()
	lastHeartbeat := ""
	var lastReadErr error
	for {
		var pollErr error
		result, err := readRemoteResultReference(ctx, storage, bucketID, token)
		if err != nil {
			if errors.Is(err, errInvalidRemoteResult) {
				return nil, fmt.Errorf("read remote backup result: %w", err)
			}
			pollErr = fmt.Errorf("read remote backup result: %w", err)
		}
		if result != nil {
			return result, nil
		}
		reader, version, err := versioned.GetVersionedFile(ctx, remoteObjectKey(bucketID, token, "heartbeat"))
		if err == nil {
			_ = reader.Close()
			if version != lastHeartbeat {
				lastHeartbeat = version
				if !o.registry.RenewRemote(token, remoteLeaseTimeout) {
					return nil, errors.New("remote backup lease expired")
				}
			}
		} else if !errors.Is(err, backupinfra.ErrFileNotFound) {
			pollErr = fmt.Errorf("read remote heartbeat: %w", err)
		}
		lastReadErr = pollErr
		if !o.registry.IsAliveJob(&raftcmdpb.BackupJob{JobId: token.JobID, StartedAtAppliedIndex: token.StartIndex, ExecutorNodeId: token.ExecutorNode}) {
			if lastReadErr != nil {
				return nil, fmt.Errorf("remote backup heartbeat timed out after storage read failure: %w", lastReadErr)
			}

			return nil, errors.New("remote backup heartbeat timed out")
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}
