// Copyright 2021 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Modified by Formance for integration with Ledger.
package testing

import (
	"path/filepath"
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/pkg/v3/pbutil"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap/zaptest"

	"github.com/formancehq/ledger/v3/internal/proto/walmembershippb"
	wal "github.com/formancehq/ledger/v3/internal/storage/wal/etcdwal"
)

func NewTmpWAL(tb testing.TB, reqs []*etcdserverpb.InternalRaftRequest) (*wal.WAL, string) {
	tb.Helper()
	dir := tb.TempDir()
	tmpPath := filepath.Join(dir, "wal")
	lg := zaptest.NewLogger(tb)
	w, err := wal.Create(lg, tmpPath, nil)
	if err != nil {
		tb.Fatalf("Failed to create WAL: %v", err)
	}
	err = w.Close()
	if err != nil {
		tb.Fatalf("Failed to close WAL: %v", err)
	}
	if len(reqs) != 0 {
		w, err = wal.Open(lg, tmpPath, &walmembershippb.SnapshotRecord{})
		if err != nil {
			tb.Fatalf("Failed to open WAL: %v", err)
		}

		var state *raftpb.HardState
		_, state, _, err = w.ReadAll()
		if err != nil {
			tb.Fatalf("Failed to read WAL: %v", err)
		}
		var entries []*raftpb.Entry
		for _, req := range reqs {
			entries = append(entries, &raftpb.Entry{
				Term:  new(uint64(1)),
				Index: new(uint64(1)),
				Type:  raftpb.EntryNormal.Enum(),
				Data:  pbutil.MustMarshalMessage(req),
			})
		}
		err = w.Save(state, entries)
		if err != nil {
			tb.Fatalf("Failed to save WAL: %v", err)
		}
		err = w.Close()
		if err != nil {
			tb.Fatalf("Failed to close WAL: %v", err)
		}
	}

	w, err = wal.OpenForRead(lg, tmpPath, &walmembershippb.SnapshotRecord{})
	if err != nil {
		tb.Fatalf("Failed to open WAL: %v", err)
	}

	return w, tmpPath
}

func Reopen(tb testing.TB, walPath string) *wal.WAL {
	tb.Helper()
	lg := zaptest.NewLogger(tb)
	w, err := wal.OpenForRead(lg, walPath, &walmembershippb.SnapshotRecord{})
	if err != nil {
		tb.Fatalf("Failed to open WAL: %v", err)
	}

	return w
}
