package events

import (
	"encoding/json"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/eventspb"
)

func TestLogEventType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		log          *commonpb.Log
		expectedType commonpb.EventType
	}{
		{
			name: "CREATED_LEDGER",
			log: &commonpb.Log{
				Sequence: 1,
				Payload: &commonpb.LogPayload{
					Type: &commonpb.LogPayload_CreateLedger{
						CreateLedger: &commonpb.CreatedLedgerLog{
							Name:      "orders",
							CreatedAt: &commonpb.Timestamp{Data: 1000},
						},
					},
				},
			},
			expectedType: commonpb.EventType_CREATED_LEDGER,
		},
		{
			name: "DELETED_LEDGER",
			log: &commonpb.Log{
				Sequence: 2,
				Payload: &commonpb.LogPayload{
					Type: &commonpb.LogPayload_DeleteLedger{
						DeleteLedger: &commonpb.DeletedLedgerLog{
							Name:      "orders",
							DeletedAt: &commonpb.Timestamp{Data: 2000},
						},
					},
				},
			},
			expectedType: commonpb.EventType_DELETED_LEDGER,
		},
		{
			name: "COMMITTED_TRANSACTION",
			log: &commonpb.Log{
				Sequence: 3,
				Payload: &commonpb.LogPayload{
					Type: &commonpb.LogPayload_Apply{
						Apply: &commonpb.ApplyLedgerLog{
							LedgerName: "payments",
							Log: &commonpb.LedgerLog{
								Date: &commonpb.Timestamp{Data: 3000},
								Id:   1,
								Data: &commonpb.LedgerLogPayload{
									Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
										CreatedTransaction: &commonpb.CreatedTransaction{
											Transaction: &commonpb.Transaction{Id: 1},
										},
									},
								},
							},
						},
					},
				},
			},
			expectedType: commonpb.EventType_COMMITTED_TRANSACTION,
		},
		{
			name: "REVERTED_TRANSACTION",
			log: &commonpb.Log{
				Sequence: 4,
				Payload: &commonpb.LogPayload{
					Type: &commonpb.LogPayload_Apply{
						Apply: &commonpb.ApplyLedgerLog{
							LedgerName: "payments",
							Log: &commonpb.LedgerLog{
								Date: &commonpb.Timestamp{Data: 4000},
								Id:   2,
								Data: &commonpb.LedgerLogPayload{
									Payload: &commonpb.LedgerLogPayload_RevertedTransaction{
										RevertedTransaction: &commonpb.RevertedTransaction{
											RevertedTransactionId: 1,
											RevertTransaction:     &commonpb.Transaction{Id: 2},
										},
									},
								},
							},
						},
					},
				},
			},
			expectedType: commonpb.EventType_REVERTED_TRANSACTION,
		},
		{
			name: "SAVED_METADATA",
			log: &commonpb.Log{
				Sequence: 5,
				Payload: &commonpb.LogPayload{
					Type: &commonpb.LogPayload_Apply{
						Apply: &commonpb.ApplyLedgerLog{
							LedgerName: "orders",
							Log: &commonpb.LedgerLog{
								Date: &commonpb.Timestamp{Data: 5000},
								Id:   3,
								Data: &commonpb.LedgerLogPayload{
									Payload: &commonpb.LedgerLogPayload_SavedMetadata{
										SavedMetadata: &commonpb.SavedMetadata{
											Target: &commonpb.Target{
												Target: &commonpb.Target_Account{
													Account: &commonpb.TargetAccount{Addr: "user:123"},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			expectedType: commonpb.EventType_SAVED_METADATA,
		},
		{
			name: "ACCOUNT_METADATA_UPDATED",
			log: &commonpb.Log{
				Sequence: 8,
				Payload: &commonpb.LogPayload{
					Type: &commonpb.LogPayload_Apply{
						Apply: &commonpb.ApplyLedgerLog{
							LedgerName: "orders",
							Log: &commonpb.LedgerLog{
								Date: &commonpb.Timestamp{Data: 8000},
								Id:   6,
								Data: &commonpb.LedgerLogPayload{
									Payload: &commonpb.LedgerLogPayload_AccountMetadataUpdated{
										AccountMetadataUpdated: &commonpb.AccountMetadataUpdated{
											AccountMetadata: map[string]*commonpb.MetadataMap{
												"users:alice": {},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			expectedType: commonpb.EventType_ACCOUNT_METADATA_UPDATED,
		},
		{
			name: "DELETED_METADATA",
			log: &commonpb.Log{
				Sequence: 6,
				Payload: &commonpb.LogPayload{
					Type: &commonpb.LogPayload_Apply{
						Apply: &commonpb.ApplyLedgerLog{
							LedgerName: "orders",
							Log: &commonpb.LedgerLog{
								Date: &commonpb.Timestamp{Data: 6000},
								Id:   4,
								Data: &commonpb.LedgerLogPayload{
									Payload: &commonpb.LedgerLogPayload_DeletedMetadata{
										DeletedMetadata: &commonpb.DeletedMetadata{
											Target: &commonpb.Target{
												Target: &commonpb.Target_Account{
													Account: &commonpb.TargetAccount{Addr: "user:123"},
												},
											},
											Key: "status",
										},
									},
								},
							},
						},
					},
				},
			},
			expectedType: commonpb.EventType_DELETED_METADATA,
		},
		{
			name: "SKIPPED_ORDER",
			log: &commonpb.Log{
				Sequence: 7,
				Payload: &commonpb.LogPayload{
					Type: &commonpb.LogPayload_Apply{
						Apply: &commonpb.ApplyLedgerLog{
							LedgerName: "orders",
							Log: &commonpb.LedgerLog{
								Date: &commonpb.Timestamp{Data: 7000},
								Id:   5,
								Data: &commonpb.LedgerLogPayload{
									Payload: &commonpb.LedgerLogPayload_OrderSkipped{
										OrderSkipped: &commonpb.OrderSkippedLog{

											Details: commonpb.MustFailureDetails("TRANSACTION_REFERENCE_CONFLICT", map[string]string{"reference": "ref-1"}),
										},
									},
								},
							},
						},
					},
				},
			},
			expectedType: commonpb.EventType_SKIPPED_ORDER,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			require.Equal(t, tc.expectedType, logEventType(tc.log))
		})
	}
}

func TestAccountMetadataUpdatedEventTypeFilter(t *testing.T) {
	t.Parallel()

	log := &commonpb.Log{Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{
		Log: &commonpb.LedgerLog{Data: &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_AccountMetadataUpdated{}}},
	}}}}

	savedMetadataOnly := &Emitter{config: EmitterConfig{
		EventTypes: map[commonpb.EventType]struct{}{commonpb.EventType_SAVED_METADATA: {}},
	}}
	require.False(t, matchesAuditEvent(savedMetadataOnly.config.EventTypes, []*commonpb.Log{log}))

	accountMetadataOnly := &Emitter{config: EmitterConfig{
		EventTypes: map[commonpb.EventType]struct{}{commonpb.EventType_ACCOUNT_METADATA_UPDATED: {}},
	}}
	require.True(t, matchesAuditEvent(accountMetadataOnly.config.EventTypes, []*commonpb.Log{log}))
}

func TestAccountMetadataUpdatedEventProjection(t *testing.T) {
	t.Parallel()

	log := &commonpb.Log{
		Sequence: 8,
		Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{
			Apply: &commonpb.ApplyLedgerLog{
				LedgerName: "orders",
				Log: &commonpb.LedgerLog{
					Date: &commonpb.Timestamp{Data: 8000},
					Data: &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_AccountMetadataUpdated{
						AccountMetadataUpdated: &commonpb.AccountMetadataUpdated{
							AccountMetadata: map[string]*commonpb.MetadataMap{
								"users:alice": {Values: map[string]*commonpb.MetadataValue{"tier": commonpb.NewStringValue("gold")}},
							},
						},
					}},
				},
			},
		}},
	}
	require.Equal(t, commonpb.EventType_ACCOUNT_METADATA_UPDATED, logEventType(log))

	envelope, err := serializeAuditEvent(projectAuditEvent(nil, &auditpb.AuditEntry{}, nil, []*commonpb.Log{log}), FormatJSON)
	require.NoError(t, err)
	require.Contains(t, string(envelope), "users:alice")
	require.Contains(t, string(envelope), "gold")
	require.NotContains(t, string(envelope), "targetType")
	require.NotContains(t, string(envelope), "targetId")
}

func TestSerializeAuditEvent_JSONLedgerLogOutput(t *testing.T) {
	t.Parallel()

	wantLog := &commonpb.LedgerLog{
		Id:   7,
		Date: &commonpb.Timestamp{Data: 1_700_000_000_000_000},
		Data: &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
			CreatedTransaction: &commonpb.CreatedTransaction{
				Transaction: &commonpb.Transaction{
					Id:        9,
					Reference: "order-456",
					Postings: []*commonpb.Posting{
						commonpb.NewColoredPosting("world", "alice", "USD/2", "pending", big.NewInt(1000)),
					},
					Metadata: map[string]*commonpb.MetadataValue{"note": commonpb.NewStringValue("checkout")},
				},
				AccountMetadata: map[string]*commonpb.MetadataMap{
					"alice": {Values: map[string]*commonpb.MetadataValue{"tier": commonpb.NewStringValue("gold")}},
				},
			},
		}},
	}
	log := &commonpb.Log{
		Sequence: 42,
		Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{
			Apply: &commonpb.ApplyLedgerLog{LedgerName: "orders", Log: wantLog},
		}},
	}
	event := projectAuditEvent(nil, &auditpb.AuditEntry{Sequence: 5}, nil, []*commonpb.Log{log})

	data, err := serializeAuditEvent(event, FormatJSON)
	require.NoError(t, err)
	require.NotContains(t, string(data), `"createdTransaction":`)
	require.Contains(t, string(data), `"data":{"transaction":`)
	require.Contains(t, string(data), `"type":"NEW_TRANSACTION"`)
	require.Equal(t, uint64(42), event.GetLogs()[0].GetSequence())
	var response struct {
		Logs []struct {
			Payload struct {
				Apply struct {
					Log json.RawMessage `json:"log"`
				} `json:"apply"`
			} `json:"payload"`
		} `json:"logs"`
	}
	require.NoError(t, json.Unmarshal(data, &response))
	require.JSONEq(t, `{
		"id":7,"date":"2023-11-14T22:13:20Z","type":"NEW_TRANSACTION",
		"data":{
			"transaction":{"id":9,"reference":"order-456","reverted":false,
				"postings":[{"source":"world","destination":"alice","asset":"USD/2","color":"pending","amount":1000}],
				"metadata":{"note":"checkout"}},
			"accountMetadata":{"alice":{"tier":"gold"}}
		}
	}`, string(response.Logs[0].Payload.Apply.Log))
}

func TestSerializeAuditEvent_UnsupportedFormat(t *testing.T) {
	t.Parallel()

	_, err := serializeAuditEvent(&eventspb.AuditEvent{}, Format("xml"))
	require.ErrorContains(t, err, "unsupported event format")
}
