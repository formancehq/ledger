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

// BackupJobState is the read-only Raft-applied view used by both coordinator
// and follower worker. It never participates in deterministic FSM apply.
type BackupJobState interface {
	ActiveByDestination(*raftcmdpb.BackupDestination) *raftcmdpb.BackupJob
	ForEachActive(func(*raftcmdpb.BackupJob))
}

type remoteResult struct {
	Token            ExecutorLease         `json:"token"`
	Manifest         *backupinfra.Manifest `json:"manifest,omitempty"`
	Result           *backupinfra.Result   `json:"result,omitempty"`
	StoreIncarnation string                `json:"storeIncarnation,omitempty"`
	Error            string                `json:"error,omitempty"`
}

func remoteObjectKey(bucketID string, token ExecutorLease, suffix string) string {
	return fmt.Sprintf("%s/remote-jobs/%016x-%016x-%016x.%s", bucketID, token.JobID, token.StartIndex, token.ExecutorNode, suffix)
}

func writeRemoteAssignment(ctx context.Context, storage backupinfra.ConditionalManifestStorage, bucketID string, token ExecutorLease) error {
	data := []byte("assigned")

	return storage.PutFileIfVersion(ctx, remoteObjectKey(bucketID, token, "assignment"), bytes.NewReader(data), int64(len(data)), "")
}

func awaitRemoteAssignment(ctx context.Context, storage backupinfra.Storage, bucketID string, token ExecutorLease) error {
	ticker := time.NewTicker(remotePollInterval)
	defer ticker.Stop()
	for {
		reader, err := storage.GetFile(ctx, remoteObjectKey(bucketID, token, "assignment"))
		if err == nil {
			return reader.Close()
		}
		if !errors.Is(err, backupinfra.ErrFileNotFound) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func readRemoteResult(ctx context.Context, storage backupinfra.Storage, bucketID string, token ExecutorLease) (*remoteResult, error) {
	reader, err := storage.GetFile(ctx, remoteObjectKey(bucketID, token, "result.json"))
	if errors.Is(err, backupinfra.ErrFileNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = reader.Close() }()
	var result remoteResult
	if err := json.NewDecoder(io.LimitReader(reader, 64<<20)).Decode(&result); err != nil {
		return nil, err
	}
	if result.Token != token {
		return nil, errors.New("remote backup result has wrong Raft generation")
	}

	return &result, nil
}

func writeRemoteResult(ctx context.Context, storage backupinfra.Storage, bucketID string, result remoteResult) error {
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
	for {
		result, err := readRemoteResult(ctx, storage, bucketID, token)
		if err != nil {
			return nil, fmt.Errorf("read remote backup result: %w", err)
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
			return nil, fmt.Errorf("read remote heartbeat: %w", err)
		}
		if !o.registry.IsAliveJob(&raftcmdpb.BackupJob{JobId: token.JobID, StartedAtAppliedIndex: token.StartIndex, ExecutorNodeId: token.ExecutorNode}) {
			return nil, errors.New("remote backup heartbeat timed out")
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}
