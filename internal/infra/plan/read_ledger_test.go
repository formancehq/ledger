package plan

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestReadLedgerHotCacheObservesReplacementWithoutStore(t *testing.T) {
	t.Parallel()
	c, err := cache.New(1000, nil)
	require.NoError(t, err)
	// No attrs or store is supplied: any disk access fails this test.
	builder := &Builder{cache: c}
	key := (domain.LedgerKey{Name: "ledger"}).Bytes()
	id, tag := attributes.MakeKey(key)
	initial := &commonpb.LedgerInfo{Name: "ledger", Id: 1}
	c.Ledgers.Gen1().Put(id, attributes.Entry[*commonpb.LedgerInfo]{Tag: tag, Data: initial})
	first, err := builder.ReadLedger("ledger")
	require.NoError(t, err)
	require.Equal(t, uint32(1), first.GetId())

	updated := initial.CloneVT()
	updated.Id = 2
	c.Ledgers.Put(id, attributes.Entry[*commonpb.LedgerInfo]{Tag: tag, Data: updated})
	second, err := builder.ReadLedger("ledger")
	require.NoError(t, err)
	require.Equal(t, uint32(2), second.GetId())
	require.Equal(t, uint32(1), first.GetId(), "replacement preserves an earlier immutable observation")
	second.Mutate().Id = 3
	latest, err := builder.ReadLedger("ledger")
	require.NoError(t, err)
	require.Equal(t, uint32(2), latest.GetId(), "mutating an owned clone cannot alter the cached value")
}

func readLedgerFixture(tb testing.TB) (*Builder, *cache.Cache) {
	tb.Helper()
	store, err := dal.NewStore(tb.TempDir(), logging.Testing(), noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
	require.NoError(tb, err)
	tb.Cleanup(func() { require.NoError(tb, store.Close()) })
	c, err := cache.New(1000, nil)
	require.NoError(tb, err)

	return &Builder{cache: c, attrs: attributes.New(), store: store}, c
}

func TestReadLedgerFallback(t *testing.T) {
	t.Parallel()
	for _, marker := range []string{"miss", "nil", "deleted"} {
		for _, present := range []bool{false, true} {
			name := marker + "/absent"
			if present {
				name = marker + "/present"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				builder, c := readLedgerFixture(t)
				key := (domain.LedgerKey{Name: "ledger"}).Bytes()
				id, tag := attributes.MakeKey(key)
				if present {
					batch := builder.store.OpenWriteSession()
					_, err := builder.attrs.Ledger.Set(batch, key, &commonpb.LedgerInfo{Name: "ledger", Id: 7})
					require.NoError(t, err)
					require.NoError(t, batch.Commit())
				}
				switch marker {
				case "nil":
					c.Ledgers.Put(id, attributes.Entry[*commonpb.LedgerInfo]{Tag: tag})
				case "deleted":
					c.Ledgers.Put(id, attributes.Entry[*commonpb.LedgerInfo]{Tag: tag, Deleted: true, Data: &commonpb.LedgerInfo{Id: 99}})
				}
				size := c.Ledgers.Size()
				got, err := builder.ReadLedger("ledger")
				require.NoError(t, err)
				if present {
					require.NotNil(t, got)
					require.Equal(t, uint32(7), got.GetId())
				} else {
					require.Nil(t, got)
				}
				require.Equal(t, size, c.Ledgers.Size(), "cold reads never seed the shared cache")
			})
		}
	}
}

func TestReadLedgerCollisionPrecedesMarkerHandling(t *testing.T) {
	t.Parallel()
	for _, marker := range []string{"live", "nil", "deleted"} {
		t.Run(marker, func(t *testing.T) {
			t.Parallel()
			c, err := cache.New(1000, nil)
			require.NoError(t, err)
			key := (domain.LedgerKey{Name: "ledger"}).Bytes()
			id, tag := attributes.MakeKey(key)
			entry := attributes.Entry[*commonpb.LedgerInfo]{Tag: tag + 1}
			if marker == "live" {
				entry.Data = &commonpb.LedgerInfo{Id: 99}
			}
			entry.Deleted = marker == "deleted"
			c.Ledgers.Put(id, entry)
			got, err := (&Builder{cache: c}).ReadLedger("ledger")
			var collision *attributes.ErrCollisionDetected
			require.ErrorAs(t, err, &collision)
			require.Nil(t, got)
			require.Equal(t, key, collision.Bytes)
			require.Equal(t, tag+1, collision.OriginalTag)
			require.Equal(t, tag, collision.NewTag)
		})
	}
}

func BenchmarkReadLedger(b *testing.B) {
	for _, hot := range []bool{false, true} {
		name := "store"
		if hot {
			name = "cache"
		}
		b.Run(name, func(b *testing.B) {
			builder, c := readLedgerFixture(b)
			key := (domain.LedgerKey{Name: "ledger"}).Bytes()
			info := &commonpb.LedgerInfo{Name: "ledger", Id: 7}
			batch := builder.store.OpenWriteSession()
			_, err := builder.attrs.Ledger.Set(batch, key, info)
			require.NoError(b, err)
			require.NoError(b, batch.Commit())
			if hot {
				id, tag := attributes.MakeKey(key)
				c.Ledgers.Put(id, attributes.Entry[*commonpb.LedgerInfo]{Tag: tag, Data: info})
			}
			b.ReportAllocs()
			for b.Loop() {
				got, err := builder.ReadLedger("ledger")
				if err != nil {
					b.Fatal(err)
				}
				if got.GetId() != 7 {
					b.Fatal("unexpected ledger")
				}
			}
		})
	}
}
