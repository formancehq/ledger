package ctrl

import (
	"container/list"
	"maps"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// accountTypeCache retains the most recently read chart for a bounded number
// of ledgers. Entries are matched against the request snapshot, never a live
// invalidation signal: stale and checkpoint reads must use their own chart.
// This is a read-side optimization, independent of the FSM attribute cache.
type accountTypeCache struct {
	mu       sync.Mutex
	entries  map[string]*list.Element
	order    *list.List
	capacity int
}

type accountTypeCacheEntry struct {
	ledger   string
	types    map[string]*commonpb.AccountType
	once     sync.Once
	compiled []accounttype.CompiledType
}

func newAccountTypeCache(capacity int) *accountTypeCache {
	return &accountTypeCache{
		entries:  make(map[string]*list.Element),
		order:    list.New(),
		capacity: capacity,
	}
}

// get takes ownership of info's freshly decoded account types. Callers must
// not mutate that map or its messages after passing them to the cache.
func (c *accountTypeCache) get(info *commonpb.LedgerInfo) []accounttype.CompiledType {
	if len(info.GetAccountTypes()) == 0 {
		return nil
	}
	entry := c.entry(info)
	// Compile outside the cache lock. Concurrent reads of the same chart share
	// one compilation without blocking reads of other ledgers.
	entry.once.Do(func() {
		entry.compiled = accounttype.CompileTypes(entry.types)
	})

	return entry.compiled
}

func (c *accountTypeCache) entry(info *commonpb.LedgerInfo) *accountTypeCacheEntry {
	c.mu.Lock()
	defer c.mu.Unlock()

	if element, ok := c.entries[info.GetName()]; ok {
		entry := element.Value.(*accountTypeCacheEntry)
		if maps.EqualFunc(entry.types, info.GetAccountTypes(), func(a, b *commonpb.AccountType) bool {
			return proto.Equal(a, b)
		}) {
			c.order.MoveToFront(element)

			return entry
		}
		c.order.Remove(element)
		delete(c.entries, info.GetName())
	}
	if c.order.Len() >= c.capacity {
		oldest := c.order.Back()
		delete(c.entries, oldest.Value.(*accountTypeCacheEntry).ledger)
		c.order.Remove(oldest)
	}
	entry := &accountTypeCacheEntry{ledger: info.GetName(), types: info.GetAccountTypes()}
	c.entries[entry.ledger] = c.order.PushFront(entry)

	return entry
}
