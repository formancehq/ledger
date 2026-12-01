// Package keys defines the durable removed-member key shared by membership
// persistence and the FSM's write-only recovery operation.
package keys

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func RemovedMember(nodeID uint64, instanceID []byte) ([]byte, error) {
	if len(instanceID) != 16 {
		return nil, fmt.Errorf("instance_id must be 16 bytes, got %d", len(instanceID))
	}
	if nodeID == 0 {
		return nil, errors.New("node ID must be non-zero")
	}
	key := make([]byte, 26)
	key[0], key[1] = dal.ZoneClusterPersistent, dal.SubGlobRemovedMembers
	binary.BigEndian.PutUint64(key[2:10], nodeID)
	copy(key[10:], instanceID)

	return key, nil
}
