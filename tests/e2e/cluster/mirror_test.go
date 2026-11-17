//go:build e2e

package cluster

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	v2 "github.com/formancehq/ledger/v3/internal/adapter/v2"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	"github.com/formancehq/ledger/v3/pkg/testserver"
	"github.com/formancehq/ledger/v3/tests/e2e/testutil"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// mockV2Server simulates a v2 ledger API for mirror integration tests.
type mockV2Server struct {
	mu       sync.Mutex
	logs     []v2.V2Log
	srv      *httptest.Server
	requests int
	sourceID string

	// gate is a pass-through barrier held by the test, not by the handler: the
	// handler acquires and immediately releases it before doing anything, so
	// pause() parks every in-flight request at the door. Deliberately separate
	// from mu so requestCount() stays answerable while requests are parked.
	gate sync.Mutex
}

func newMockV2Server() *mockV2Server {
	m := &mockV2Server{sourceID: rand.Text()}
	m.srv = httptest.NewServer(http.HandlerFunc(m.handler))
	return m
}

func (m *mockV2Server) URL() string {
	return m.srv.URL + "/" + m.sourceID
}

func (m *mockV2Server) Close() {
	m.srv.Close()
}

// addLog appends a v2 log to the mock server's data.
func (m *mockV2Server) addLog(log v2.V2Log) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.logs = append(m.logs, log)
}

// requestCount reports how many fetches the mirror worker has made. A worker
// that has been stopped makes no further requests, so a count that stops rising
// is the observable for teardown.
func (m *mockV2Server) requestCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.requests
}

// pause blocks every subsequent request at the handler entry, before the
// request counter moves, until resume is called. It makes "no source fetch has
// happened yet" a fact rather than a race: a spec that needs to observe state
// the mirror worker would overwrite can pause, take its sample, then resume.
func (m *mockV2Server) pause() {
	m.gate.Lock()
}

// resume releases requests parked by pause.
func (m *mockV2Server) resume() {
	m.gate.Unlock()
}

// handler models the v2.4.7 public log-list contract: descending by default,
// explicit ascending sort, and a numeric id filter. Page size never selects
// ordering, and the unsupported "after" parameter is ignored by upstream.
func (m *mockV2Server) handler(w http.ResponseWriter, r *http.Request) {
	// Other mirror workers can outlive their mock source. If the OS reuses a
	// closed source's port, its requests must not reach this fixture's data or
	// count as polling by this fixture's worker.
	if !strings.HasPrefix(r.URL.Path, "/"+m.sourceID+"/") {
		http.NotFound(w, r)
		return
	}

	// Park before the counter moves, so a paused mock leaves requestCount
	// untouched. See pause.
	m.gate.Lock()
	m.gate.Unlock() //nolint:staticcheck // intentional pass-through barrier, not a critical section

	m.mu.Lock()
	defer m.mu.Unlock()

	m.requests++

	q := r.URL.Query()
	pageSize := 100
	if raw := q.Get("pageSize"); raw != "" {
		var err error
		pageSize, err = strconv.Atoi(raw)
		if err != nil || pageSize <= 0 {
			http.Error(w, "invalid pageSize", http.StatusBadRequest)
			return
		}
	}

	var afterID uint64
	if raw := q.Get("query"); raw != "" {
		var filter struct {
			GT struct {
				ID uint64 `json:"id"`
			} `json:"$gt"`
		}
		if err := json.Unmarshal([]byte(raw), &filter); err != nil {
			http.Error(w, "invalid query", http.StatusBadRequest)
			return
		}
		afterID = filter.GT.ID
	}

	var result []v2.V2Log
	for _, log := range m.logs {
		if q.Get("query") == "" || log.ID > afterID {
			result = append(result, log)
		}
	}
	slices.SortFunc(result, func(a, b v2.V2Log) int {
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})
	if q.Get("sort") != "id:asc" {
		slices.Reverse(result)
	}
	hasMore := len(result) > pageSize
	if hasMore {
		result = result[:pageSize]
	}

	w.Header().Set("Content-Type", "application/json")
	writeJSONBody(w, v2.V2LogPage{
		Cursor: v2.V2LogCursor{
			PageSize: pageSize,
			HasMore:  hasMore,
			Data:     result,
		},
	})
}

func newV2TransactionLog(id uint64, txID uint64, source, destination, amount, asset string) v2.V2Log {
	data, _ := json.Marshal(v2.V2NewTransactionData{
		Transaction: v2.V2Transaction{
			ID: txID,
			Postings: []v2.V2Posting{{
				Source:      source,
				Destination: destination,
				Amount:      json.Number(amount),
				Asset:       asset,
			}},
			Timestamp: time.Now().Format(time.RFC3339Nano),
		},
	})
	return v2.V2Log{
		ID:   id,
		Type: "NEW_TRANSACTION",
		Date: time.Now().Format(time.RFC3339Nano),
		Data: data,
	}
}

func newV2TransactionLogWithMetadata(id uint64, txID uint64, source, destination, amount, asset string, metadata map[string]string) v2.V2Log {
	data, _ := json.Marshal(v2.V2NewTransactionData{
		Transaction: v2.V2Transaction{
			ID: txID,
			Postings: []v2.V2Posting{{
				Source:      source,
				Destination: destination,
				Amount:      json.Number(amount),
				Asset:       asset,
			}},
			Metadata:  metadata,
			Timestamp: time.Now().Format(time.RFC3339Nano),
		},
	})
	return v2.V2Log{
		ID:   id,
		Type: "NEW_TRANSACTION",
		Date: time.Now().Format(time.RFC3339Nano),
		Data: data,
	}
}

func newV2SetMetadataLog(id uint64, targetType, targetID string, metadata map[string]string) v2.V2Log {
	rawTargetID, _ := json.Marshal(targetID)
	data, _ := json.Marshal(v2.V2SetMetadataData{
		TargetType: targetType,
		TargetID:   rawTargetID,
		Metadata:   metadata,
	})
	return v2.V2Log{
		ID:   id,
		Type: "SET_METADATA",
		Date: time.Now().Format(time.RFC3339Nano),
		Data: data,
	}
}

var _ = Describe("Mirror", Ordered, func() {
	var (
		ctx    context.Context
		client servicepb.BucketServiceClient
	)

	BeforeAll(func() {
		var node *testutil.ServiceWithClient
		ctx, node = testutil.SetupSingleNode(testserver.WithMirrorPromotionCatchUpActivation())
		client = node.Client
	})

	Context("When creating a mirror ledger", func() {
		It("Should create a mirror ledger with HTTP source", func() {
			mockV2 := newMockV2Server()
			defer mockV2.Close()

			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_CreateLedger{
					CreateLedger: &servicepb.CreateLedgerRequest{
						Name: "mirror-http",
						Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR,
						MirrorSource: &commonpb.MirrorSourceConfig{
							LedgerName: "default",
							Type: &commonpb.MirrorSourceConfig_Http{
								Http: &commonpb.HttpMirrorSourceConfig{
									BaseUrl: mockV2.URL(),
								},
							},
						},
					},
				},
			}))
			Expect(err).To(Succeed())

			// Verify the ledger exists and is in mirror mode
			ledger, err := client.GetLedger(ctx, &servicepb.GetLedgerRequest{
				Ledger: "mirror-http",
			})
			Expect(err).To(Succeed())
			Expect(ledger.Name).To(Equal("mirror-http"))
			Expect(ledger.Mode).To(Equal(commonpb.LedgerMode_LEDGER_MODE_MIRROR))
		})

		It("Should create a mirror ledger with Postgres source config", func() {
			// This spec verifies the stored configuration, not the source
			// connection. A missing local socket fails immediately, so source
			// initialization cannot block reconciliation of later fixtures on DNS.
			query := url.Values{"host": {GinkgoT().TempDir()}, "user": {"fixture"}}
			dsn := "postgres:///ledger?" + query.Encode()
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_CreateLedger{
					CreateLedger: &servicepb.CreateLedgerRequest{
						Name: "mirror-pg",
						Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR,
						MirrorSource: &commonpb.MirrorSourceConfig{
							LedgerName: "default",
							Type: &commonpb.MirrorSourceConfig_Postgres{
								Postgres: &commonpb.PostgresMirrorSourceConfig{
									Dsn: dsn,
								},
							},
						},
					},
				},
			}))
			Expect(err).To(Succeed())

			ledger, err := client.GetLedger(ctx, &servicepb.GetLedgerRequest{
				Ledger: "mirror-pg",
			})
			Expect(err).To(Succeed())
			Expect(ledger.Mode).To(Equal(commonpb.LedgerMode_LEDGER_MODE_MIRROR))
		})
	})

	Context("When writing to a mirror ledger (write guard)", Ordered, func() {
		BeforeAll(func() {
			mockV2 := newMockV2Server()
			DeferCleanup(mockV2.Close)

			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_CreateLedger{
					CreateLedger: &servicepb.CreateLedgerRequest{
						Name: "mirror-guard",
						Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR,
						MirrorSource: &commonpb.MirrorSourceConfig{
							LedgerName: "default",
							Type: &commonpb.MirrorSourceConfig_Http{
								Http: &commonpb.HttpMirrorSourceConfig{
									BaseUrl: mockV2.URL(),
								},
							},
						},
					},
				},
			}))
			Expect(err).To(Succeed())
		})

		It("Should reject creating transactions on mirror ledger", func() {
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateTransactionAction("mirror-guard", []*commonpb.Posting{
				actions.NewPosting("world", "users:001", big.NewInt(100), "USD"),
			}, nil, nil)))
			Expect(err).To(HaveOccurred())

			st, ok := status.FromError(err)
			Expect(ok).To(BeTrue())
			Expect(st.Code()).To(Equal(codes.FailedPrecondition))

			info := actions.ExtractGRPCErrorInfo(err)
			Expect(info).NotTo(BeNil())
			Expect(info.Reason).To(Equal(domain.ErrReasonLedgerInMirrorMode))
		})

		It("Should reject saving metadata on mirror ledger", func() {
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.SaveAccountMetadataAction("mirror-guard", "users:001", map[string]string{"key": "val"})))
			Expect(err).To(HaveOccurred())

			st, ok := status.FromError(err)
			Expect(ok).To(BeTrue())
			Expect(st.Code()).To(Equal(codes.FailedPrecondition))
		})

		It("Should reject deleting metadata on mirror ledger", func() {
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.DeleteAccountMetadataAction("mirror-guard", "users:001", "key")))
			Expect(err).To(HaveOccurred())

			st, ok := status.FromError(err)
			Expect(ok).To(BeTrue())
			Expect(st.Code()).To(Equal(codes.FailedPrecondition))
		})

		It("Should allow setting metadata field type on mirror ledger", func() {
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.SetMetadataFieldTypeAction("mirror-guard", commonpb.TargetType_TARGET_TYPE_ACCOUNT, "category", commonpb.MetadataType_METADATA_TYPE_STRING)))
			Expect(err).To(Succeed())
		})

		It("Should allow removing metadata field type on mirror ledger", func() {
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.RemoveMetadataFieldTypeAction("mirror-guard", commonpb.TargetType_TARGET_TYPE_ACCOUNT, "category")))
			Expect(err).To(Succeed())
		})
	})

	Context("When syncing from a v2 source", Ordered, func() {
		var mockV2 *mockV2Server

		BeforeAll(func() {
			mockV2 = newMockV2Server()
			DeferCleanup(mockV2.Close)

			// Seed v2 logs before creating the mirror
			first := newV2TransactionLog(1, 0, "world", "users:001", "100", "USD/2")
			first.Date = "2023-11-14T22:13:20.123456Z"
			mockV2.addLog(first)
			second := newV2TransactionLog(2, 1, "world", "users:002", "200", "EUR/2")
			second.Date = "2023-11-14T22:14:00Z"
			mockV2.addLog(second)
			mockV2.addLog(newV2SetMetadataLog(3, "ACCOUNT", "users:001", map[string]string{"role": "admin"}))

			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_CreateLedger{
					CreateLedger: &servicepb.CreateLedgerRequest{
						Name: "mirror-sync",
						Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR,
						MirrorSource: &commonpb.MirrorSourceConfig{
							LedgerName: "default",
							Type: &commonpb.MirrorSourceConfig_Http{
								Http: &commonpb.HttpMirrorSourceConfig{
									BaseUrl: mockV2.URL(),
								},
							},
						},
					},
				},
			}))
			Expect(err).To(Succeed())
		})

		It("Should sync transactions from v2", func() {
			// Wait for mirror worker to sync the v2 logs
			Eventually(func(g Gomega) {
				txs, err := listAllTransactions(ctx, client, "mirror-sync", 10, 0)
				g.Expect(err).To(Succeed())

				// We expect at least 2 transactions from the v2 logs, with their
				// original v2 insertion chronology preserved end-to-end.
				g.Expect(len(txs)).To(BeNumerically(">=", 2))

				insertedAtByID := make(map[uint64]uint64, len(txs))
				for _, tx := range txs {
					insertedAtByID[tx.GetId()] = tx.GetInsertedAt().GetData()
				}
				g.Expect(insertedAtByID).To(HaveKeyWithValue(uint64(0), uint64(1700000000123456)))
				g.Expect(insertedAtByID).To(HaveKeyWithValue(uint64(1), uint64(1700000040000000)))
			}).Within(15 * time.Second).ProbeEvery(500 * time.Millisecond).Should(Succeed())
		})

		It("Should query the source insertion chronology through the inserted_at index", func() {
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateBuiltinTxIndexAction(
				"mirror-sync",
				commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_INSERTED_AT,
			)))
			Expect(err).To(Succeed())
			Expect(actions.WaitForBuiltinIndexReady(
				ctx,
				client,
				"mirror-sync",
				commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_INSERTED_AT,
			)).To(Succeed())

			_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_CreatePreparedQuery{CreatePreparedQuery: &servicepb.CreatePreparedQueryRequest{
					Ledger: "mirror-sync",
					Query: &commonpb.PreparedQuery{
						Name:   "first-source-ingestion-window",
						Target: commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS,
						Filter: actions.InsertedAtRangeFilter(1700000000000000, 1700000000500000),
					},
				}},
			}))
			Expect(err).To(Succeed())

			result, err := client.ExecutePreparedQuery(ctx, &servicepb.ExecutePreparedQueryRequest{
				Ledger:    "mirror-sync",
				QueryName: "first-source-ingestion-window",
				Mode:      commonpb.QueryMode_QUERY_MODE_LIST,
			})
			Expect(err).To(Succeed())
			Expect(result.GetCursor().GetTransactionData()).To(HaveLen(1))
			Expect(result.GetCursor().GetTransactionData()[0].GetId()).To(Equal(uint64(0)))
		})

		It("Should sync account metadata from v2", func() {
			Eventually(func(g Gomega) {
				account, err := client.GetAccount(ctx, &servicepb.GetAccountRequest{
					Ledger:  "mirror-sync",
					Address: "users:001",
				})
				g.Expect(err).To(Succeed())
				g.Expect(account).NotTo(BeNil())

				roleVal := actions.FindMetadataValue(account.Metadata, "role")
				g.Expect(roleVal).NotTo(BeNil())
				g.Expect(roleVal.GetStringValue()).To(Equal("admin"))
			}).Within(15 * time.Second).ProbeEvery(500 * time.Millisecond).Should(Succeed())
		})
	})

	It("Should preserve every transaction across ascending HTTP pages and a tail append", func() {
		mockV2 := newMockV2Server()
		DeferCleanup(mockV2.Close)
		const ledgerName = "mirror-http-pagination"
		for id := uint64(1); id <= 3; id++ {
			mockV2.addLog(newV2TransactionLog(id, id-1, "world", fmt.Sprintf("users:%d", id), strconv.FormatUint(id*100, 10), "USD/2"))
		}
		_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
			Type: &servicepb.Request_CreateLedger{
				CreateLedger: &servicepb.CreateLedgerRequest{
					Name: ledgerName,
					Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR,
					MirrorSource: &commonpb.MirrorSourceConfig{
						LedgerName: "default",
						BatchSize:  2,
						Type: &commonpb.MirrorSourceConfig_Http{
							Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: mockV2.URL()},
						},
					},
				},
			},
		}))
		Expect(err).To(Succeed())

		assertSynced := func(count uint64) {
			Eventually(func(g Gomega) {
				txs, err := listAllTransactions(ctx, client, ledgerName, 10, 0)
				g.Expect(err).To(Succeed())
				g.Expect(txs).To(HaveLen(int(count)), "every real transaction must survive; a reached cursor alone can hide synthetic gaps")
				byID := make(map[uint64]*commonpb.Transaction, len(txs))
				for _, tx := range txs {
					byID[tx.GetId()] = tx
				}
				for id := uint64(0); id < count; id++ {
					g.Expect(byID).To(HaveKey(id))
					g.Expect(byID[id].GetPostings()).To(HaveLen(1))
					g.Expect(byID[id].GetPostings()[0].GetDestination()).To(Equal(fmt.Sprintf("users:%d", id+1)))
				}
				info, err := client.GetLedger(ctx, &servicepb.GetLedgerRequest{Ledger: ledgerName})
				g.Expect(err).To(Succeed())
				g.Expect(info.GetMirrorSyncProgress().GetCursor()).To(Equal(count))
				g.Expect(info.GetMirrorSyncProgress().GetSourceLogCount()).To(Equal(count))
			}).Within(20 * time.Second).ProbeEvery(250 * time.Millisecond).Should(Succeed())
		}
		assertSynced(3)

		// After reaching the tail, continue from the nonzero durable boundary.
		// A retained exhausted page cursor must not hide newly appended logs.
		mockV2.addLog(newV2TransactionLog(4, 3, "world", "users:4", "400", "USD/2"))
		mockV2.addLog(newV2TransactionLog(5, 4, "world", "users:5", "500", "USD/2"))
		assertSynced(5)
	})

	Context("When syncing with CEL rewrite rules", Ordered, func() {
		var mockV2 *mockV2Server

		BeforeAll(func() {
			mockV2 = newMockV2Server()
			DeferCleanup(mockV2.Close)

			// tx 0: address carries a ":worker:001" lock-avoidance shard to strip,
			// and metadata to transform.
			mockV2.addLog(newV2TransactionLogWithMetadata(1, 0, "world", "users:acme:worker:001:main", "100", "USD/2", map[string]string{"kind": "payout"}))
			// tx 1: marked to be dropped by a CEL rule.
			mockV2.addLog(newV2TransactionLogWithMetadata(2, 1, "world", "users:bob", "5", "USD/2", map[string]string{"skip": "yes"}))
			// tx 2: ordinary transaction that survives untouched.
			mockV2.addLog(newV2TransactionLog(3, 2, "world", "users:carol", "7", "USD/2"))

			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_CreateLedger{
					CreateLedger: &servicepb.CreateLedgerRequest{
						Name: "mirror-cel",
						Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR,
						MirrorSource: &commonpb.MirrorSourceConfig{
							LedgerName: "default",
							Type: &commonpb.MirrorSourceConfig_Http{
								Http: &commonpb.HttpMirrorSourceConfig{
									BaseUrl: mockV2.URL(),
								},
							},
							RewriteRules: []*commonpb.MirrorRewriteRule{
								// Strip ":worker:<n>" from every address, whichever variant carries it.
								{Scope: &commonpb.MirrorRewriteRule_AnyVariant{AnyVariant: &commonpb.AnyVariantRule{
									Actions: []*commonpb.AnyVariantAction{{
										Action: &commonpb.AnyVariantAction_RewriteAddress{
											RewriteAddress: &commonpb.RewriteAddressAction{Pattern: ":worker:\\d+", Replacement: ""},
										},
									}},
								}}},
								// Tag every created transaction with a marker.
								{Scope: &commonpb.MirrorRewriteRule_CreatedTransaction{CreatedTransaction: &commonpb.CreatedTransactionRule{
									Actions: []*commonpb.CreatedTransactionAction{{
										Action: &commonpb.CreatedTransactionAction_SetMetadata{
											SetMetadata: &commonpb.SetMetadataAction{
												Key:    "mirrored",
												Source: &commonpb.SetMetadataAction_Value{Value: "true"},
											},
										},
									}},
								}}},
								// Never mirror transactions flagged skip=yes.
								{Scope: &commonpb.MirrorRewriteRule_CreatedTransaction{CreatedTransaction: &commonpb.CreatedTransactionRule{
									Match: `has(log.metadata.skip) && log.metadata["skip"].string_value == "yes"`,
									Actions: []*commonpb.CreatedTransactionAction{{
										Action: &commonpb.CreatedTransactionAction_Drop{Drop: &commonpb.DropAction{}},
									}},
								}}},
							},
						},
					},
				},
			}))
			Expect(err).To(Succeed())
		})

		It("Should rewrite posting addresses and drop matched transactions", func() {
			// Only tx 0 (rewritten) and tx 2 (carol) survive; tx 1 is dropped
			// into a fill-gap, so exactly two transactions are mirrored.
			Eventually(func(g Gomega) {
				txs, err := listAllTransactions(ctx, client, "mirror-cel", 10, 0)
				g.Expect(err).To(Succeed())
				g.Expect(txs).To(HaveLen(2))

				destinations := map[string]bool{}
				for _, tx := range txs {
					for _, p := range tx.GetPostings() {
						destinations[p.GetDestination()] = true
					}
				}

				// ":worker:001" stripped from the rewritten address.
				g.Expect(destinations).To(HaveKey("users:acme:main"))
				g.Expect(destinations).To(HaveKey("users:carol"))
				// The dropped transaction's destination never lands.
				g.Expect(destinations).NotTo(HaveKey("users:bob"))
			}).Within(15 * time.Second).ProbeEvery(500 * time.Millisecond).Should(Succeed())
		})

		It("Should transform transaction metadata", func() {
			Eventually(func(g Gomega) {
				txs, err := listAllTransactions(ctx, client, "mirror-cel", 10, 0)
				g.Expect(err).To(Succeed())

				var rewritten *commonpb.Transaction
				for _, tx := range txs {
					for _, p := range tx.GetPostings() {
						if p.GetDestination() == "users:acme:main" {
							rewritten = tx
						}
					}
				}
				g.Expect(rewritten).NotTo(BeNil())

				// setMetadata added the marker; the original v2 metadata is kept.
				mirrored := actions.FindMetadataValue(rewritten.GetMetadata(), "mirrored")
				g.Expect(mirrored).NotTo(BeNil())
				g.Expect(mirrored.GetStringValue()).To(Equal("true"))

				kind := actions.FindMetadataValue(rewritten.GetMetadata(), "kind")
				g.Expect(kind).NotTo(BeNil())
				g.Expect(kind.GetStringValue()).To(Equal("payout"))
			}).Within(15 * time.Second).ProbeEvery(500 * time.Millisecond).Should(Succeed())
		})

		It("Should reject creating a mirror ledger with an invalid CEL rule", func() {
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_CreateLedger{
					CreateLedger: &servicepb.CreateLedgerRequest{
						Name: "mirror-cel-invalid",
						Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR,
						MirrorSource: &commonpb.MirrorSourceConfig{
							LedgerName: "default",
							Type: &commonpb.MirrorSourceConfig_Http{
								Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: mockV2.URL()},
							},
							RewriteRules: []*commonpb.MirrorRewriteRule{
								// Scope is set but `match` is an invalid CEL expression:
								// admission must reject the rule at compile time.
								{Scope: &commonpb.MirrorRewriteRule_AnyVariant{AnyVariant: &commonpb.AnyVariantRule{
									Match: `this is not valid cel`,
								}}},
							},
						},
					},
				},
			}))
			Expect(err).To(HaveOccurred())

			st, ok := status.FromError(err)
			Expect(ok).To(BeTrue())
			Expect(st.Code()).To(Equal(codes.InvalidArgument))
		})
	})

	Context("When promoting a mirror ledger", Ordered, func() {
		var mockV2 *mockV2Server

		BeforeAll(func() {
			mockV2 = newMockV2Server()
			DeferCleanup(mockV2.Close)

			mockV2.addLog(newV2TransactionLog(1, 0, "world", "users:001", "50", "USD/2"))

			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_CreateLedger{
					CreateLedger: &servicepb.CreateLedgerRequest{
						Name: "mirror-promote",
						Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR,
						MirrorSource: &commonpb.MirrorSourceConfig{
							LedgerName: "default",
							Type: &commonpb.MirrorSourceConfig_Http{
								Http: &commonpb.HttpMirrorSourceConfig{
									BaseUrl: mockV2.URL(),
								},
							},
						},
					},
				},
			}))
			Expect(err).To(Succeed())

			// Wait for sync to complete
			Eventually(func(g Gomega) {
				txs, err := listAllTransactions(ctx, client, "mirror-promote", 10, 0)
				g.Expect(err).To(Succeed())
				g.Expect(len(txs)).To(BeNumerically(">=", 1))
			}).Within(15 * time.Second).ProbeEvery(500 * time.Millisecond).Should(Succeed())
		})

		It("Should promote ledger from mirror to normal mode", func() {
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_PromoteLedger{
					PromoteLedger: &servicepb.PromoteLedgerRequest{
						Ledger: "mirror-promote",
					},
				},
			}))
			Expect(err).To(Succeed())

			// Verify mode changed to NORMAL
			ledger, err := client.GetLedger(ctx, &servicepb.GetLedgerRequest{
				Ledger: "mirror-promote",
			})
			Expect(err).To(Succeed())
			Expect(ledger.Mode).To(Equal(commonpb.LedgerMode_LEDGER_MODE_NORMAL))
			Expect(ledger.MirrorSource).To(BeNil())
		})

		It("Should allow writing to the promoted ledger", func() {
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateTransactionAction("mirror-promote", []*commonpb.Posting{
				actions.NewPosting("world", "users:002", big.NewInt(200), "USD/2"),
			}, nil, nil)))
			Expect(err).To(Succeed())
		})
	})

	Context("When mirroring v2 colored assets", Ordered, func() {
		createMirror := func(name, baseURL string, mappings ...*commonpb.MirrorAssetMapping) error {
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_CreateLedger{
					CreateLedger: &servicepb.CreateLedgerRequest{
						Name: name,
						Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR,
						MirrorSource: &commonpb.MirrorSourceConfig{
							LedgerName:    "default",
							Type:          &commonpb.MirrorSourceConfig_Http{Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: baseURL}},
							AssetMappings: mappings,
						},
					},
				},
			}))

			return err
		}
		// Reads redact MirrorSyncError.message (EN-1632); the exact diagnostic
		// is pinned by the translator and worker unit tests.
		syncError := func(g Gomega, name string) *commonpb.MirrorSyncError {
			info, err := client.GetLedger(ctx, &servicepb.GetLedgerRequest{Ledger: name})
			g.Expect(err).To(Succeed())

			return info.GetMirrorSyncProgress().GetError()
		}

		It("Should map a colored v2 asset into a v3 colored bucket spendable after promotion", func() {
			mockV2 := newMockV2Server()
			DeferCleanup(mockV2.Close)
			mockV2.addLog(newV2TransactionLog(1, 0, "world", "users:001", "100", "USDT_ETHEREUM/6"))

			Expect(createMirror("mirror-colored", mockV2.URL(),
				&commonpb.MirrorAssetMapping{SourceAsset: "USDT_ETHEREUM/6", Asset: "USDT/6", Color: "ETHEREUM"},
			)).To(Succeed())

			Eventually(func(g Gomega) {
				account, err := client.GetAccount(ctx, &servicepb.GetAccountRequest{Ledger: "mirror-colored", Address: "users:001"})
				g.Expect(err).To(Succeed())
				balances := map[string]string{}
				for _, entry := range account.GetVolumes() {
					balances[entry.GetAsset()+`\`+entry.GetColor()] = entry.GetVolumes().GetBalance().DecimalString()
				}
				g.Expect(balances).To(Equal(map[string]string{`USDT/6\ETHEREUM`: "100"}))
			}).Within(15 * time.Second).ProbeEvery(500 * time.Millisecond).Should(Succeed())

			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_PromoteLedger{PromoteLedger: &servicepb.PromoteLedgerRequest{Ledger: "mirror-colored"}},
			}))
			Expect(err).To(Succeed())

			_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateTransactionAction("mirror-colored", []*commonpb.Posting{
				commonpb.NewColoredPosting("users:001", "users:002", "USDT/6", "ETHEREUM", big.NewInt(100)),
			}, nil, nil)))
			Expect(err).To(Succeed(), "the mirrored colored balance must be spendable from its v3 bucket")
		})

		for _, tc := range []struct {
			name, ledger, asset string
			mappings            []*commonpb.MirrorAssetMapping
		}{
			{
				name: "unmapped underscore asset", ledger: "mirror-unmapped", asset: "USDT_ETHEREUM/6",
			},
			{
				name: "zero precision", ledger: "mirror-zero-precision", asset: "USD/0",
			},
			{
				name: "collision with an uncolored target", ledger: "mirror-collision", asset: "USD",
				mappings: []*commonpb.MirrorAssetMapping{{SourceAsset: "USD/0", Asset: "USD"}},
			},
		} {
			It("Should stall on "+tc.name, func() {
				mockV2 := newMockV2Server()
				DeferCleanup(mockV2.Close)
				mockV2.addLog(newV2TransactionLog(1, 0, "world", "users:001", "100", tc.asset))

				Expect(createMirror(tc.ledger, mockV2.URL(), tc.mappings...)).To(Succeed())

				Eventually(func(g Gomega) {
					g.Expect(syncError(g, tc.ledger).GetOccurredAt().GetData()).NotTo(BeZero())
				}).Within(15 * time.Second).ProbeEvery(500 * time.Millisecond).Should(Succeed())
				Consistently(func(g Gomega) {
					g.Expect(syncError(g, tc.ledger)).NotTo(BeNil())
				}).Within(2 * time.Second).ProbeEvery(500 * time.Millisecond).Should(Succeed())

				txs, err := listAllTransactions(ctx, client, tc.ledger, 10, 0)
				Expect(err).To(Succeed())
				Expect(txs).To(BeEmpty())
			})
		}

		It("Should reject duplicate asset mapping sources at creation", func() {
			err := createMirror("mirror-mapping-invalid", "http://127.0.0.1:1",
				&commonpb.MirrorAssetMapping{SourceAsset: "USD/0", Asset: "USD"},
				&commonpb.MirrorAssetMapping{SourceAsset: "USD/0", Asset: "USDZERO"},
			)
			Expect(err).To(HaveOccurred())

			st, ok := status.FromError(err)
			Expect(ok).To(BeTrue())
			Expect(st.Code()).To(Equal(codes.InvalidArgument))
			Expect(st.Message()).To(Equal(`mirrorSource.assetMappings[1]: duplicate sourceAsset "USD/0"`))
		})
	})

	// Deleting a mirror ledger must tear its worker down. The teardown itself
	// lives in Manager.reconcile (unit-tested), but reconcile only runs on a
	// leadership change or a ConfigChanged notification — and that notification
	// is raised solely for sink/mirror config changes. DeleteLedger therefore
	// has to mark the mirror config as changed, or the worker survives the
	// deletion and keeps polling the v2 source, proposing ingests the FSM
	// rejects. The request counter is what pins that: it must stop rising.
	Context("When deleting a mirror ledger", Ordered, func() {
		var mockV2 *mockV2Server

		BeforeAll(func() {
			mockV2 = newMockV2Server()
			DeferCleanup(mockV2.Close)

			mockV2.addLog(newV2TransactionLog(1, 0, "world", "users:001", "50", "USD/2"))

			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_CreateLedger{
					CreateLedger: &servicepb.CreateLedgerRequest{
						Name: "mirror-delete",
						Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR,
						MirrorSource: &commonpb.MirrorSourceConfig{
							LedgerName: "default",
							Type: &commonpb.MirrorSourceConfig_Http{
								Http: &commonpb.HttpMirrorSourceConfig{
									BaseUrl: mockV2.URL(),
								},
							},
						},
					},
				},
			}))
			Expect(err).To(Succeed())

			Eventually(func(g Gomega) {
				txs, err := listAllTransactions(ctx, client, "mirror-delete", 10, 0)
				g.Expect(err).To(Succeed())
				g.Expect(len(txs)).To(BeNumerically(">=", 1))
			}).Within(15 * time.Second).ProbeEvery(500 * time.Millisecond).Should(Succeed())
		})

		It("Should stop the mirror worker once the ledger is deleted", func() {
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.DeleteLedgerAction("mirror-delete")))
			Expect(err).To(Succeed())

			// The worker may be mid-poll when the delete applies, so wait for the
			// count to stop rising. The probe interval must exceed the worker's
			// poll interval (defaultPollInterval, 5s — a package-private const
			// with no test override), or two consecutive probes can straddle a
			// gap between ticks and read the same value off a live worker. At 6s
			// apart, two equal counts mean a tick was due and did not happen.
			previous := -1
			Eventually(func(g Gomega) {
				current := mockV2.requestCount()
				defer func() { previous = current }()
				g.Expect(current).To(Equal(previous))
			}, 30*time.Second, 6*time.Second).Should(Succeed(),
				"mirror worker is still polling the source after its ledger was deleted")

			// And it stays stopped rather than merely pausing between polls: held
			// over more than two poll intervals so a worker that is merely slow
			// cannot pass.
			Consistently(mockV2.requestCount, 12*time.Second, 500*time.Millisecond).
				Should(Equal(previous))
		})

		// EN-1773 asked for a "recreate under the same name restarts from source
		// log 1" case. That lifecycle is not reachable: DeleteLedger soft-deletes
		// and the tombstone is retained, so CreateLedger for the same name is
		// rejected with ErrLedgerDeleted rather than starting a fresh mirror.
		// The nil-boundary resume path the ticket wanted to cover is already
		// pinned by TestWorker_FreshLedgerFetchesFromSourceIDOne; what belongs
		// here is the guard that makes the recreate path unreachable in the
		// first place.
		It("Should reject recreating a deleted mirror ledger under the same name", func() {
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_CreateLedger{
					CreateLedger: &servicepb.CreateLedgerRequest{
						Name: "mirror-delete",
						Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR,
						MirrorSource: &commonpb.MirrorSourceConfig{
							LedgerName: "default",
							Type: &commonpb.MirrorSourceConfig_Http{
								Http: &commonpb.HttpMirrorSourceConfig{
									BaseUrl: mockV2.URL(),
								},
							},
						},
					},
				},
			}))
			Expect(err).To(HaveOccurred())

			st, ok := status.FromError(err)
			Expect(ok).To(BeTrue())
			Expect(st.Code()).To(Equal(codes.FailedPrecondition))

			info := actions.ExtractGRPCErrorInfo(err)
			Expect(info).NotTo(BeNil())
			Expect(info.Reason).To(Equal(domain.ErrReasonLedgerDeleted))
		})
	})

	Context("When promoting a non-mirror ledger", func() {
		It("Should fail with LEDGER_NOT_IN_MIRROR_MODE", func() {
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateLedgerAction("normal-ledger-promote", nil)))
			Expect(err).To(Succeed())

			_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_PromoteLedger{
					PromoteLedger: &servicepb.PromoteLedgerRequest{
						Ledger: "normal-ledger-promote",
					},
				},
			}))
			Expect(err).To(HaveOccurred())

			st, ok := status.FromError(err)
			Expect(ok).To(BeTrue())
			Expect(st.Code()).To(Equal(codes.FailedPrecondition))

			info := actions.ExtractGRPCErrorInfo(err)
			Expect(info).NotTo(BeNil())
			Expect(info.Reason).To(Equal(domain.ErrReasonLedgerNotInMirrorMode))
		})
	})

	Context("When syncing from a v2 source with OAuth2 client credentials", Ordered, func() {
		var (
			mockV2    *authMockV2Server
			mockOAuth *mockOAuth2TokenServer
		)

		BeforeAll(func() {
			mockOAuth = newMockOAuth2TokenServer("test-client-id", "test-client-secret")
			DeferCleanup(mockOAuth.Close)

			mockV2 = newAuthMockV2Server(mockOAuth.accessToken)
			DeferCleanup(mockV2.Close)

			// Seed v2 logs before creating the mirror
			mockV2.addLog(newV2TransactionLog(1, 0, "world", "oauth2:user1", "500", "USD/2"))
			mockV2.addLog(newV2SetMetadataLog(2, "ACCOUNT", "oauth2:user1", map[string]string{"provider": "oauth2"}))

			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_CreateLedger{
					CreateLedger: &servicepb.CreateLedgerRequest{
						Name: "mirror-oauth2",
						Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR,
						MirrorSource: &commonpb.MirrorSourceConfig{
							LedgerName: "default",
							Type: &commonpb.MirrorSourceConfig_Http{
								Http: &commonpb.HttpMirrorSourceConfig{
									BaseUrl: mockV2.URL(),
									Oauth2ClientCredentials: &commonpb.OAuth2ClientCredentials{
										ClientId:      "test-client-id",
										ClientSecret:  "test-client-secret",
										TokenEndpoint: mockOAuth.TokenEndpoint(),
									},
								},
							},
						},
					},
				},
			}))
			Expect(err).To(Succeed())
		})

		It("Should obtain an OAuth2 token and sync transactions", func() {
			Eventually(func(g Gomega) {
				txs, err := listAllTransactions(ctx, client, "mirror-oauth2", 10, 0)
				g.Expect(err).To(Succeed())

				g.Expect(len(txs)).To(BeNumerically(">=", 1))
			}).Within(15 * time.Second).ProbeEvery(500 * time.Millisecond).Should(Succeed())
		})

		It("Should have used the OAuth2 token for v2 API calls", func() {
			Expect(mockV2.authenticatedRequests()).To(BeNumerically(">", 0))
			Expect(mockV2.unauthenticatedRequests()).To(Equal(int64(0)))
		})

		It("Should have requested a token from the OAuth2 server", func() {
			Expect(mockOAuth.tokenRequestCount()).To(BeNumerically(">", 0))
		})

		It("Should sync account metadata via OAuth2-authenticated requests", func() {
			Eventually(func(g Gomega) {
				account, err := client.GetAccount(ctx, &servicepb.GetAccountRequest{
					Ledger:  "mirror-oauth2",
					Address: "oauth2:user1",
				})
				g.Expect(err).To(Succeed())
				g.Expect(account).NotTo(BeNil())

				providerVal := actions.FindMetadataValue(account.Metadata, "provider")
				g.Expect(providerVal).NotTo(BeNil())
				g.Expect(providerVal.GetStringValue()).To(Equal("oauth2"))
			}).Within(15 * time.Second).ProbeEvery(500 * time.Millisecond).Should(Succeed())
		})
	})
})

// mockOAuth2TokenServer is a minimal OAuth2 token endpoint that supports
// the client_credentials grant type for testing.
type mockOAuth2TokenServer struct {
	clientID     string
	clientSecret string
	accessToken  string
	tokenReqs    atomic.Int64
	srv          *httptest.Server
}

func newMockOAuth2TokenServer(clientID, clientSecret string) *mockOAuth2TokenServer {
	m := &mockOAuth2TokenServer{
		clientID:     clientID,
		clientSecret: clientSecret,
		accessToken:  "mock-access-token-e2e",
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/token", m.handleToken)
	m.srv = httptest.NewServer(mux)
	return m
}

func (m *mockOAuth2TokenServer) TokenEndpoint() string {
	return m.srv.URL + "/token"
}

func (m *mockOAuth2TokenServer) Close() {
	m.srv.Close()
}

func (m *mockOAuth2TokenServer) tokenRequestCount() int64 {
	return m.tokenReqs.Load()
}

func (m *mockOAuth2TokenServer) handleToken(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, `{"error":"method_not_allowed"}`, http.StatusMethodNotAllowed)
		return
	}

	_ = r.ParseForm()
	if r.FormValue("grant_type") != "client_credentials" {
		http.Error(w, `{"error":"unsupported_grant_type"}`, http.StatusBadRequest)
		return
	}

	// golang.org/x/oauth2/clientcredentials sends credentials via Basic auth
	clientID, clientSecret, ok := r.BasicAuth()
	if !ok {
		clientID = r.FormValue("client_id")
		clientSecret = r.FormValue("client_secret")
	}

	if clientID != m.clientID || clientSecret != m.clientSecret {
		http.Error(w, `{"error":"invalid_client"}`, http.StatusUnauthorized)
		return
	}

	m.tokenReqs.Add(1)

	w.Header().Set("Content-Type", "application/json")
	writeJSONBody(w, map[string]any{
		"access_token": m.accessToken,
		"token_type":   "Bearer",
		"expires_in":   3600,
	})
}

// authMockV2Server is a mock v2 server that requires Bearer token authentication.
type authMockV2Server struct {
	mu            sync.Mutex
	logs          []v2.V2Log
	expectedToken string
	authReqs      atomic.Int64
	unauthReqs    atomic.Int64
	srv           *httptest.Server
	sourceID      string
}

func newAuthMockV2Server(expectedToken string) *authMockV2Server {
	m := &authMockV2Server{
		expectedToken: expectedToken,
		sourceID:      rand.Text(),
	}
	m.srv = httptest.NewServer(http.HandlerFunc(m.handler))
	return m
}

func (m *authMockV2Server) URL() string {
	return m.srv.URL + "/" + m.sourceID
}

func (m *authMockV2Server) Close() {
	m.srv.Close()
}

func (m *authMockV2Server) addLog(log v2.V2Log) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.logs = append(m.logs, log)
}

func (m *authMockV2Server) authenticatedRequests() int64 {
	return m.authReqs.Load()
}

func (m *authMockV2Server) unauthenticatedRequests() int64 {
	return m.unauthReqs.Load()
}

func (m *authMockV2Server) handler(w http.ResponseWriter, r *http.Request) {
	// Keep stale workers outside this source's authentication observables too.
	if !strings.HasPrefix(r.URL.Path, "/"+m.sourceID+"/") {
		http.NotFound(w, r)
		return
	}

	// Check Bearer token
	auth := r.Header.Get("Authorization")
	if auth != "Bearer "+m.expectedToken {
		m.unauthReqs.Add(1)
		http.Error(w, `{"error": "unauthorized"}`, http.StatusUnauthorized)
		return
	}
	m.authReqs.Add(1)

	m.mu.Lock()
	defer m.mu.Unlock()

	afterStr := r.URL.Query().Get("after")
	var afterID uint64
	if afterStr != "" {
		_, _ = fmt.Sscanf(afterStr, "%d", &afterID)
	}

	var result []v2.V2Log
	for _, log := range m.logs {
		if log.ID > afterID {
			result = append(result, log)
		}
	}

	pageSizeStr := r.URL.Query().Get("pageSize")
	pageSize := 100
	if pageSizeStr != "" {
		_, _ = fmt.Sscanf(pageSizeStr, "%d", &pageSize)
	}

	hasMore := false
	if len(result) > pageSize {
		result = result[:pageSize]
		hasMore = true
	}

	w.Header().Set("Content-Type", "application/json")
	writeJSONBody(w, v2.V2LogPage{
		Cursor: v2.V2LogCursor{
			PageSize: pageSize,
			HasMore:  hasMore,
			Data:     result,
		},
	})
}
