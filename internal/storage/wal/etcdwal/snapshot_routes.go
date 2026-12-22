package wal

import (
	"bytes"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/proto/walmembershippb"
)

// Ledger identifies the routing payload within the opaque Raft Snapshot.Data.
const snapshotRoutesPrefix = "ledger-peer-routes\x00"

func EncodeSnapshotRoutes(routes *walmembershippb.SnapshotRoutes) ([]byte, error) {
	if routes == nil {
		return nil, nil
	}

	return proto.MarshalOptions{Deterministic: true}.MarshalAppend([]byte(snapshotRoutesPrefix), routes)
}

func DecodeSnapshotRoutes(data []byte) (*walmembershippb.SnapshotRoutes, error) {
	if len(data) == 0 {
		return nil, nil
	}
	payload, ok := bytes.CutPrefix(data, []byte(snapshotRoutesPrefix))
	if !ok {
		return nil, errors.New("unrecognized Raft snapshot routing payload")
	}
	routes := &walmembershippb.SnapshotRoutes{}
	if err := proto.Unmarshal(payload, routes); err != nil {
		return nil, fmt.Errorf("decoding snapshot routes: %w", err)
	}

	return routes, nil
}
