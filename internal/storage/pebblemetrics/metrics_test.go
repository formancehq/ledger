package pebblemetrics

import (
	"math"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestToProto(t *testing.T) {
	t.Parallel()

	var m pebble.Metrics
	m.BlockCache.Size, m.BlockCache.Count, m.BlockCache.Hits, m.BlockCache.Misses = 1, 2, 3, 4
	m.Compact.Count, m.Compact.DefaultCount, m.Compact.DeleteOnlyCount = 10, 11, 12
	m.Compact.ElisionOnlyCount, m.Compact.MoveCount, m.Compact.ReadCount = 13, 14, 15
	m.Compact.RewriteCount, m.Compact.MultiLevelCount, m.Compact.EstimatedDebt = 16, 17, 18
	m.Compact.InProgressBytes, m.Compact.NumInProgress, m.Compact.MarkedFiles = 19, 20, 21
	m.Flush.Count, m.Flush.NumInProgress, m.Flush.AsIngestCount = 30, 31, 32
	m.Flush.AsIngestTableCount, m.Flush.AsIngestBytes = 33, 34
	m.MemTable.Size, m.MemTable.Count, m.MemTable.ZombieSize, m.MemTable.ZombieCount = 40, 41, 42, 43
	m.Snapshots.Count, m.Snapshots.EarliestSeqNum, m.Snapshots.PinnedKeys, m.Snapshots.PinnedSize = 50, 51, 52, 53
	m.Table.ZombieSize, m.Table.ZombieCount = 60, 61
	m.FileCache.Size, m.FileCache.TableCount, m.FileCache.Hits, m.FileCache.Misses = 70, 71, 72, 73
	m.WAL.Files, m.WAL.ObsoleteFiles, m.WAL.Size, m.WAL.BytesIn, m.WAL.BytesWritten = 80, 81, 82, 83, 84
	m.Keys.RangeKeySetsCount, m.Keys.TombstoneCount = 90, 91
	m.Levels[0] = pebble.LevelMetrics{
		TablesCount: 100, TablesSize: 101, Score: 1.5,
		TableBytesIn: 102, TableBytesIngested: 103, TableBytesMoved: 104,
		TableBytesRead: 105, TableBytesCompacted: 106, TableBytesFlushed: 107,
		TablesCompacted: 108, TablesFlushed: 109, TablesIngested: 110, TablesMoved: 111,
	}
	m.Levels[6] = pebble.LevelMetrics{TablesCount: 900, TablesSize: 901, Score: 9.5}
	// DiskSpaceUsage includes physical WAL files and local table/blob storage,
	// independently of the similarly named metrics exported above.
	m.WAL.PhysicalSize, m.WAL.ObsoletePhysicalSize = 85, 86
	m.Table.Local.LiveSize, m.Table.Local.ObsoleteSize, m.Table.Local.ZombieSize = 1000, 1001, 1002
	m.BlobFiles.Local.LiveSize, m.BlobFiles.Local.ObsoleteSize, m.BlobFiles.Local.ZombieSize = 1003, 1004, 1005

	want := &servicepb.PebbleMetrics{
		BlockCache: &servicepb.BlockCacheMetrics{Size: 1, Count: 2, Hits: 3, Misses: 4},
		Compact: &servicepb.CompactMetrics{
			Count: 10, DefaultCount: 11, DeleteOnlyCount: 12, ElisionOnlyCount: 13,
			MoveCount: 14, ReadCount: 15, RewriteCount: 16, MultiLevelCount: 17,
			EstimatedDebt: 18, InProgressBytes: 19, NumInProgress: 20, MarkedFiles: 21,
		},
		Flush:      &servicepb.FlushMetrics{Count: 30, NumInProgress: 31, AsIngestCount: 32, AsIngestTableCount: 33, AsIngestBytes: 34},
		MemTable:   &servicepb.MemTableMetrics{Size: 40, Count: 41, ZombieSize: 42, ZombieCount: 43},
		Snapshots:  &servicepb.SnapshotsMetrics{Count: 50, EarliestSeqNum: 51, PinnedKeys: 52, PinnedSize: 53},
		Table:      &servicepb.TableMetrics{ZombieSize: 60, ZombieCount: 61},
		TableCache: &servicepb.TableCacheMetrics{Size: 70, Count: 71, Hits: 72, Misses: 73},
		Wal:        &servicepb.WALMetrics{Files: 80, ObsoleteFiles: 81, Size: 82, BytesIn: 83, BytesWritten: 84},
		Keys:       &servicepb.KeysMetrics{RangeKeySetsCount: 90, TombstoneCount: 91},
		Levels: []*servicepb.LevelMetrics{
			{
				Level: 0, NumFiles: 100, Size: 101, Score: 1.5,
				BytesIn: 102, BytesIngested: 103, BytesMoved: 104, BytesRead: 105,
				BytesCompacted: 106, BytesFlushed: 107, TablesCompacted: 108,
				TablesFlushed: 109, TablesIngested: 110, TablesMoved: 111,
			},
			{Level: 1}, {Level: 2}, {Level: 3}, {Level: 4}, {Level: 5},
			{Level: 6, NumFiles: 900, Size: 901, Score: 9.5},
		},
		DiskSpaceUsage: 6205,
	}

	got := ToProto(&m)
	require.True(t, proto.Equal(want, got), "want: %v\ngot: %v", want, got)
}

func TestToProtoZeroMetrics(t *testing.T) {
	t.Parallel()

	want := &servicepb.PebbleMetrics{
		BlockCache: &servicepb.BlockCacheMetrics{}, Compact: &servicepb.CompactMetrics{},
		Flush: &servicepb.FlushMetrics{}, MemTable: &servicepb.MemTableMetrics{},
		Snapshots: &servicepb.SnapshotsMetrics{}, Table: &servicepb.TableMetrics{},
		TableCache: &servicepb.TableCacheMetrics{}, Wal: &servicepb.WALMetrics{}, Keys: &servicepb.KeysMetrics{},
		Levels: []*servicepb.LevelMetrics{{Level: 0}, {Level: 1}, {Level: 2}, {Level: 3}, {Level: 4}, {Level: 5}, {Level: 6}},
	}
	got := ToProto(&pebble.Metrics{})
	require.True(t, proto.Equal(want, got), "want: %v\ngot: %v", want, got)
}

func TestToProtoSaturatesCounts(t *testing.T) {
	t.Parallel()

	type testCase struct {
		name  string
		count int
		want  int32
	}
	tests := []testCase{
		{name: "zero"},
		{name: "within range", count: 17, want: 17},
		{name: "boundary", count: math.MaxInt32, want: math.MaxInt32},
		{name: "native maximum", count: math.MaxInt, want: math.MaxInt32},
	}
	if math.MaxInt > math.MaxInt32 {
		above := int(math.MaxInt32)
		above++
		tests = append(tests, testCase{name: "above boundary", count: above, want: math.MaxInt32})
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var m pebble.Metrics
			m.Compact.MarkedFiles, m.Snapshots.Count = tt.count, tt.count
			got := ToProto(&m)
			require.Equal(t, tt.want, got.GetCompact().GetMarkedFiles())
			require.Equal(t, tt.want, got.GetSnapshots().GetCount())
		})
	}
}
