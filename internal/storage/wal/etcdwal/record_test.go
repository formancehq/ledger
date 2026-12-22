// Copyright 2015 The etcd Authors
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
package wal

import (
	"bytes"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"

	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/walmembershippb"
)

var (
	infoData   = []byte("\b\xef\xfd\x02")
	infoRecord = append([]byte("\x0e\x00\x00\x00\x00\x00\x00\x00\b\x01\x10\x99\xb5\xe4\xd0\x03\x1a\x04"), infoData...)
)

func TestSnapshotPayloadUsesSnapshotRecordType(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	w, err := Create(nil, dir, nil)
	require.NoError(t, err)
	snapshot := &walmembershippb.SnapshotRecord{
		Index: new(uint64(5)), Term: new(uint64(2)), ConfState: &raftpb.ConfState{Voters: []uint64{1, 2}},
		Routes: &walmembershippb.SnapshotRoutes{Peers: []*raftcmdpb.PeerAddress{{
			NodeId: 2, RaftAddress: "node-2:7000", InstanceId: []byte("0000000000000002"),
		}}},
	}
	require.NoError(t, w.SaveSnapshotRecord(snapshot))
	require.NoError(t, w.Close())

	file, err := os.Open(filepath.Join(dir, walName(0, 0)))
	require.NoError(t, err)
	defer func() { require.NoError(t, file.Close()) }()
	decoder := NewDecoder(fileutil.NewFileReader(file))
	var latest walpb.Record
	for {
		var record walpb.Record
		err := decoder.Decode(&record)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		if record.GetType() == CrcType {
			decoder.UpdateCRC(record.GetCrc())
		}
		latest.Type, latest.Data = record.Type, record.GetData()
	}

	require.Equal(t, SnapshotType, latest.GetType())
	var metadata walpb.Snapshot
	require.NoError(t, proto.Unmarshal(latest.GetData(), &metadata))
	require.EqualValues(t, 5, metadata.GetIndex())
	require.EqualValues(t, 2, metadata.GetTerm())
	require.True(t, proto.Equal(snapshot.GetConfState(), metadata.GetConfState()))
	decoded, err := decodeSnapshotRecord(&latest)
	require.NoError(t, err)
	require.True(t, proto.Equal(snapshot, decoded))
}

func TestReadRecord(t *testing.T) {
	badInfoRecord := make([]byte, len(infoRecord))
	copy(badInfoRecord, infoRecord)
	badInfoRecord[len(badInfoRecord)-1] = 'a'

	tests := []struct {
		data []byte
		wr   *walpb.Record
		we   error
	}{
		{infoRecord, &walpb.Record{Type: new(int64(1)), Crc: new(crc32.Checksum(infoData, crcTable)), Data: infoData}, nil},
		{[]byte(""), &walpb.Record{}, io.EOF},
		{infoRecord[:14], &walpb.Record{}, io.ErrUnexpectedEOF},
		{infoRecord[:len(infoRecord)-len(infoData)], &walpb.Record{}, io.ErrUnexpectedEOF},
		{infoRecord[:len(infoRecord)-8], &walpb.Record{}, io.ErrUnexpectedEOF},
		{badInfoRecord, &walpb.Record{}, walpb.ErrCRCMismatch},
	}

	rec := &walpb.Record{}
	for i, tt := range tests {
		buf := bytes.NewBuffer(tt.data)
		f, err := createFileWithData(t, buf)
		if err != nil {
			t.Errorf("Unexpected error: %v", err)
		}
		decoder := NewDecoder(fileutil.NewFileReader(f))
		e := decoder.Decode(rec)
		if diff := cmp.Diff(tt.wr, rec, protocmp.Transform()); diff != "" {
			t.Errorf("#%d: block mismatch (-want +got):\n%s", i, diff)
		}
		if !errors.Is(e, tt.we) {
			t.Errorf("#%d: err = %v, want %v", i, e, tt.we)
		}
		rec = &walpb.Record{}
	}
}

func TestWriteRecord(t *testing.T) {
	b := &walpb.Record{}
	typ := int64(0xABCD)
	d := []byte("Hello world!")
	buf := new(bytes.Buffer)
	e := newEncoder(buf, 0, 0)
	require.NoError(t, e.encode(&walpb.Record{Type: new(typ), Data: d}))
	require.NoError(t, e.flush())
	f, err := createFileWithData(t, buf)
	if err != nil {
		t.Errorf("Unexpected error: %v", err)
	}
	decoder := NewDecoder(fileutil.NewFileReader(f))
	err = decoder.Decode(b)
	if err != nil {
		t.Errorf("err = %v, want nil", err)
	}
	if b.GetType() != typ {
		t.Errorf("type = %d, want %d", b.GetType(), typ)
	}
	if !bytes.Equal(b.GetData(), d) {
		t.Errorf("data = %v, want %v", b.GetData(), d)
	}
}

func createFileWithData(t *testing.T, bf *bytes.Buffer) (*os.File, error) {
	f, err := os.CreateTemp(t.TempDir(), "wal")
	if err != nil {
		return nil, err
	}
	if _, err := f.Write(bf.Bytes()); err != nil {
		return nil, err
	}
	_, err = f.Seek(0, 0)
	require.NoError(t, err)

	return f, nil
}
