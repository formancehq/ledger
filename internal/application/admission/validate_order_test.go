package admission

import (
	"bytes"
	"math/big"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	gproto "google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
)

// Keep direct order fixtures on the same admission gate as requestToOrder.
func validateOrder(order *raftcmdpb.Order) error {
	return (&Admission{}).validateOrder(order)
}

// Match generated validation errors by their stable code without recreating
// admission-owned sentinels for the same protobuf rule.
func validationCode(code string) error {
	return &proto.FieldError{Code: code}
}

func TestGeneratedInitialAccountTypeMapValidation(t *testing.T) {
	t.Parallel()
	create := &raftcmdpb.CreateLedgerOrder{AccountTypes: map[string]*commonpb.AccountType{
		"wallet":  {Pattern: "users:{id}"},
		"missing": nil,
	}}
	require.NoError(t, create.ValidateInput())
	create.AccountTypes["wallet"] = &commonpb.AccountType{Pattern: string(make([]byte, 4097))}
	require.ErrorIs(t, create.ValidateInput(), domain.ErrAccountTypePatternTooLong)
	create.AccountTypes = map[string]*commonpb.AccountType{"a": {}, string(make([]byte, 257)): {}}
	require.ErrorIs(t, create.ValidateInput(), domain.ErrAccountTypeNameTooLong)
}

func TestValidateOrder_LedgerScopedPayloadRequired(t *testing.T) {
	t.Parallel()

	order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "ledger"}}}
	err := validateOrder(order)
	var payloadRequired *proto.OrderPayloadRequired
	require.ErrorAs(t, err, &payloadRequired)
	require.Equal(t, "payload", payloadRequired.Path)
	require.Equal(t, "required_oneof", payloadRequired.Rule)
	require.Equal(t, "ORDER_PAYLOAD_REQUIRED", payloadRequired.Code)

	// The rule checks oneof selection, not the contents of a selected arm.
	order.GetLedgerScoped().Payload = &raftcmdpb.LedgerScopedOrder_DeleteLedger{}
	require.NoError(t, validateOrder(order))
}

func TestGeneratedOrderRecursiveValidation(t *testing.T) {
	t.Parallel()
	ledger := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: "ledger", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{}},
	}}}
	var actionRequired *proto.ApplyOrderDataRequired
	require.ErrorAs(t, ledger.ValidateInput(), &actionRequired)
	require.NoError(t, ledger.ValidateInputLocal())

	system := &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
		Payload: &raftcmdpb.SystemScopedOrder_AddEventsSink{AddEventsSink: &raftcmdpb.AddEventsSinkOrder{
			Config: &commonpb.SinkConfig{Name: "sink", Type: &commonpb.SinkConfig_Nats{Nats: &commonpb.NatsSinkConfig{Url: "missing-scheme"}}},
		}},
	}}}
	var invalidURL *proto.SinkNatsUrlInvalid
	require.ErrorAs(t, system.ValidateInput(), &invalidURL)
	require.ErrorAs(t, validateOrder(system), &invalidURL)
}

func TestGeneratedMirrorSourceRecursiveValidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		src  *commonpb.MirrorSourceConfig
		code string
	}{
		{
			name: "HTTP URL",
			src: &commonpb.MirrorSourceConfig{Type: &commonpb.MirrorSourceConfig_Http{
				Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: "missing-scheme"},
			}},
			code: "MIRROR_HTTP_URL_INVALID",
		},
		{
			name: "PostgreSQL URL",
			src: &commonpb.MirrorSourceConfig{Type: &commonpb.MirrorSourceConfig_Postgres{
				Postgres: &commonpb.PostgresMirrorSourceConfig{Dsn: "host=db"},
			}},
			code: "MIRROR_POSTGRES_URL_INVALID",
		},
		{
			name: "IAM region",
			src: &commonpb.MirrorSourceConfig{Type: &commonpb.MirrorSourceConfig_Postgres{
				Postgres: &commonpb.PostgresMirrorSourceConfig{
					Dsn:        "postgres://db/ledger",
					AwsIamAuth: &commonpb.PostgresAwsIamAuth{},
				},
			}},
			code: "MIRROR_IAM_REGION_REQUIRED",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "mirror",
				Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{
					Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR, MirrorSource: tc.src,
				}},
			}}}
			for _, err := range []error{order.ValidateInput(), validateOrder(order)} {
				var field *proto.FieldError
				require.ErrorAs(t, err, &field)
				require.Equal(t, tc.code, field.Code)
			}
		})
	}
}

func TestGeneratedLedgerNameReservation(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"_", "_system"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			order := &raftcmdpb.LedgerScopedOrder{Ledger: name, Payload: &raftcmdpb.LedgerScopedOrder_DeleteLedger{}}
			var reserved *proto.LedgerNameReservedPrefix
			require.ErrorAs(t, order.ValidateInputLocal(), &reserved)
			require.Equal(t, "ledger", reserved.Path)
			require.Equal(t, "forbidden_strings", reserved.Rule)
			require.ErrorIs(t, reserved, validationCode("LEDGER_NAME_RESERVED_PREFIX"))
		})
	}
	valid := &raftcmdpb.LedgerScopedOrder{Ledger: "_internal", Payload: &raftcmdpb.LedgerScopedOrder_DeleteLedger{}}
	require.NoError(t, valid.ValidateInputLocal())
}

func TestGeneratedPostingAssetMatchesDomainInvariant(t *testing.T) {
	t.Parallel()
	for _, asset := range []string{
		"USD", "USD/1", "USD/9", "USD/10", "USD/99", "USD/100", "USD/199", "USD/200", "USD/249", "USD/255",
		"", "usd", "USD/0", "USD/01", "USD/256", "USD/999", "USD/", "USD/1/2", "CUSTOM_TOKEN", strings.Repeat("A", 18),
	} {
		t.Run(asset, func(t *testing.T) {
			t.Parallel()
			posting := &commonpb.Posting{Source: "users:alice", Destination: "world", Amount: &commonpb.Uint256{}, Asset: asset}
			err := posting.ValidateInput()
			if domain.ValidateAsset(asset) == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, domain.ErrAssetInvalid)
			}
		})
	}
}

func TestGeneratedPostingAddressesMatchDomainInvariant(t *testing.T) {
	t.Parallel()
	for _, address := range []string{
		"users:alice", "_world", strings.Repeat("a", 256),
		"", "users:", ":alice", "users::alice", "users:alice/", ":bad!", strings.Repeat("a", 257),
	} {
		t.Run(address, func(t *testing.T) {
			t.Parallel()
			for _, destination := range []bool{false, true} {
				posting := &commonpb.Posting{Source: "users:alice", Destination: "world", Amount: &commonpb.Uint256{}, Asset: "USD"}
				if destination {
					posting.Destination = address
				} else {
					posting.Source = address
				}
				err := posting.ValidateInput()
				want := domain.ValidateAccountAddress(address)
				if want == nil {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, want)
				}
			}
		})
	}
}

func TestValidateOrder_ApplyDataRequired(t *testing.T) {
	t.Parallel()
	order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: "ledger", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{}},
	}}}
	var required *proto.ApplyOrderDataRequired
	require.ErrorAs(t, validateOrder(order), &required)
	require.Equal(t, "data", required.Path)
	require.Equal(t, "required_oneof", required.Rule)
}

func TestGeneratedLedgerApplyOrderRecursiveValidation(t *testing.T) {
	t.Parallel()
	posting := &commonpb.Posting{Source: "world", Destination: "alice", Amount: &commonpb.Uint256{}, Asset: "USD"}
	apply := &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{
		Postings: []*commonpb.Posting{posting, {Source: "world", Destination: "alice", Asset: "USD"}},
	}}}
	require.NoError(t, apply.ValidateInputLocal())
	var missingAmount *proto.PostingAmountRequired
	require.ErrorAs(t, apply.ValidateInput(), &missingAmount)

	apply.GetCreateTransaction().Reference = strings.Repeat("r", domain.MaxTransactionReferenceLength+1)
	var longReference *proto.TransactionReferenceTooLong
	require.ErrorAs(t, apply.ValidateInput(), &longReference)

	apply.GetCreateTransaction().Reference = ""
	apply.GetCreateTransaction().Postings[1].Amount = &commonpb.Uint256{}
	require.NoError(t, apply.ValidateInput())
	apply.GetCreateTransaction().Postings[1] = nil
	var emptyAddress *proto.AccountAddressEmpty
	require.ErrorAs(t, apply.ValidateInput(), &emptyAddress)

	// A nil selected payload satisfies oneof presence but the custom content
	// validator rejects it before recursion.
	apply.Data = &raftcmdpb.LedgerApplyOrder_CreateTransaction{}
	require.ErrorIs(t, apply.ValidateInput(), domain.ErrEmptyTransaction)
}

func TestGeneratedInputByteLimitBoundaries(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		valid    func() error
		invalid  func() error
		wantRule string
	}{
		{"transaction reference", func() error {
			return (&raftcmdpb.CreateTransactionOrder{Reference: strings.Repeat("r", domain.MaxTransactionReferenceLength)}).ValidateInput()
		}, func() error {
			return (&raftcmdpb.CreateTransactionOrder{Reference: strings.Repeat("r", domain.MaxTransactionReferenceLength+1)}).ValidateInput()
		}, "max_bytes"},
		{"script reference", func() error {
			return (&raftcmdpb.ExecuteNumscriptOrder{Reference: strings.Repeat("r", domain.MaxTransactionReferenceLength)}).ValidateInput()
		}, func() error {
			return (&raftcmdpb.ExecuteNumscriptOrder{Reference: strings.Repeat("r", domain.MaxTransactionReferenceLength+1)}).ValidateInput()
		}, "max_bytes"},
		{"account type name", func() error {
			return (&raftcmdpb.RemoveAccountTypeOrder{Name: strings.Repeat("a", domain.MaxAccountTypeNameLength)}).ValidateInput()
		}, func() error {
			return (&raftcmdpb.RemoveAccountTypeOrder{Name: strings.Repeat("a", domain.MaxAccountTypeNameLength+1)}).ValidateInput()
		}, "max_bytes"},
		{"signing key", func() error {
			return (&raftcmdpb.RegisterSigningKeyOrder{PublicKey: bytes.Repeat([]byte{1}, 32)}).ValidateInput()
		}, func() error {
			return (&raftcmdpb.RegisterSigningKeyOrder{PublicKey: bytes.Repeat([]byte{1}, 31)}).ValidateInput()
		}, "exact_bytes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, tc.valid())
			var fieldErr *proto.FieldError
			require.ErrorAs(t, tc.invalid(), &fieldErr)
			require.Equal(t, tc.wantRule, fieldErr.Rule)
		})
	}
}

func TestValidateOrder_AccountTypeFactBounds(t *testing.T) {
	t.Parallel()
	order := func() *raftcmdpb.Order {
		return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: "l", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{}},
		}}}
	}
	add := order()
	add.GetLedgerScoped().GetApply().Data = &raftcmdpb.LedgerApplyOrder_AddAccountType{AddAccountType: &raftcmdpb.AddAccountTypeOrder{
		AccountType: &commonpb.AccountType{Name: strings.Repeat("a", 257), Pattern: strings.Repeat("a", 4097)},
	}}
	err := validateOrder(add)
	require.ErrorIs(t, err, domain.ErrAccountTypeNameTooLong)
	var nameErr *proto.AccountTypeNameTooLong
	require.ErrorAs(t, err, &nameErr)

	add.GetLedgerScoped().GetApply().GetAddAccountType().AccountType.Name = "wallet"
	err = validateOrder(add)
	require.ErrorIs(t, err, domain.ErrAccountTypePatternTooLong)
	var patternErr *proto.AccountTypePatternTooLong
	require.ErrorAs(t, err, &patternErr)

	remove := order()
	remove.GetLedgerScoped().GetApply().Data = &raftcmdpb.LedgerApplyOrder_RemoveAccountType{RemoveAccountType: &raftcmdpb.RemoveAccountTypeOrder{Name: strings.Repeat("a", 257)}}
	require.ErrorIs(t, validateOrder(remove), domain.ErrAccountTypeNameTooLong)

	create := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: "l", Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{
			AccountTypes: map[string]*commonpb.AccountType{strings.Repeat("a", 257): {Pattern: "wallet:{id}"}},
		}},
	}}}
	require.ErrorIs(t, validateOrder(create), domain.ErrAccountTypeNameTooLong)

	create.GetLedgerScoped().GetCreateLedger().AccountTypes = map[string]*commonpb.AccountType{
		"": {Pattern: "wallet:{id}"},
	}
	err = validateOrder(create)
	var invalidPattern *proto.InvalidPattern
	require.ErrorAs(t, err, &invalidPattern)
	require.Equal(t, domain.ErrReasonInvalidPattern, invalidPattern.Reason())
	require.Equal(t, "invalid pattern \"\": account type name is required", err.Error())

	create.GetLedgerScoped().GetCreateLedger().AccountTypes = map[string]*commonpb.AccountType{
		"wallet": {Pattern: strings.Repeat("a", 4097)},
	}
	require.ErrorIs(t, validateOrder(create), domain.ErrAccountTypePatternTooLong)
}

func TestValidateOrderRejectsInvalidUTF8BeforeProposal(t *testing.T) {
	t.Parallel()
	order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: "l", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
			Data: &raftcmdpb.LedgerApplyOrder_RemoveAccountType{RemoveAccountType: &raftcmdpb.RemoveAccountTypeOrder{Name: string([]byte{0xff})}},
		}},
	}}}
	wire, err := order.MarshalVT()
	require.NoError(t, err)
	var decoded raftcmdpb.Order
	require.NoError(t, decoded.UnmarshalVT(wire), "the VT codec accepts malformed strings")
	err = validateOrder(&decoded)
	require.Error(t, err)
	var business *domain.BusinessError
	require.ErrorAs(t, err, &business)
	require.Equal(t, domain.ErrReasonValidation, business.Reason())
	message, facts, overridden := business.PublicDetails()
	require.True(t, overridden)
	require.Equal(t, "request contains invalid UTF-8", message)
	require.Empty(t, facts)
	var utf8Error *proto.OrderInvalidUtf8
	require.ErrorAs(t, err, &utf8Error)
	require.Equal(t, "ORDER_INVALID_UTF8", utf8Error.ValidationCode())

	order.GetLedgerScoped().GetApply().Data = nil
	order.GetLedgerScoped().Payload = &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{
		AccountTypes: map[string]*commonpb.AccountType{string([]byte{0xff}): {Pattern: "wallet:{id}"}},
	}}
	require.Error(t, validateOrder(order), "map keys must also be validated")
}

func TestValidateOrderUTF8HandlesDeeplyNestedMessages(t *testing.T) {
	t.Parallel()
	filter := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LogId{
		LogId: &commonpb.LogIdCondition{Cond: &commonpb.UintCondition{}},
	}}
	for range 1000 {
		filter = &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_And{
			And: &commonpb.AndFilter{Filters: []*commonpb.QueryFilter{filter}},
		}}
	}
	order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: "l", Payload: &raftcmdpb.LedgerScopedOrder_CreatePreparedQuery{
			CreatePreparedQuery: &raftcmdpb.CreatePreparedQueryOrder{Query: &commonpb.PreparedQuery{
				Name: "q", Target: commonpb.QueryTarget_QUERY_TARGET_LOGS, Filter: filter,
			}},
		},
	}}}
	require.True(t, proto.ValidInputUTF8(order.ProtoReflect()))
	require.ErrorIs(t, validateOrder(order), domain.ErrFilterTooDeep)
}

func TestValidateOrderUTF8PreservesSupportedFilterDepth(t *testing.T) {
	t.Parallel()
	filter := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LogId{
		LogId: &commonpb.LogIdCondition{Cond: &commonpb.UintCondition{}},
	}}
	for range domain.MaxFilterDepth - 1 {
		filter = &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_And{
			And: &commonpb.AndFilter{Filters: []*commonpb.QueryFilter{filter}},
		}}
	}
	order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: "l", Payload: &raftcmdpb.LedgerScopedOrder_CreatePreparedQuery{
			CreatePreparedQuery: &raftcmdpb.CreatePreparedQueryOrder{Query: &commonpb.PreparedQuery{
				Name: "q", Target: commonpb.QueryTarget_QUERY_TARGET_LOGS, Filter: filter,
			}},
		},
	}}}
	require.NoError(t, validateOrder(order))
}

func TestValidateOrder_TransactionReferenceFactBound(t *testing.T) {
	t.Parallel()
	order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: "l", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
			Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{
				Reference: strings.Repeat("r", domain.MaxTransactionReferenceLength+1),
				Script:    &commonpb.Script{Plain: "send [USD/2 1] (source = @world destination = @users:alice)"},
			}},
		}},
	}}}
	require.ErrorIs(t, validateOrder(order), domain.ErrTransactionReferenceTooLong)
}

func TestValidateOrder_ExecuteNumscriptReferenceFactBound(t *testing.T) {
	t.Parallel()
	order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: "l", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
			Data: &raftcmdpb.LedgerApplyOrder_ExecuteNumscript{ExecuteNumscript: &raftcmdpb.ExecuteNumscriptOrder{
				Script:    &commonpb.Script{Plain: "send [USD/2 1] (source = @world destination = @users:alice)"},
				Reference: strings.Repeat("r", domain.MaxTransactionReferenceLength+1),
			}},
		}},
	}}}
	require.ErrorIs(t, validateOrder(order), domain.ErrTransactionReferenceTooLong)
}

func TestValidateOrder_LedgerName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		order   *raftcmdpb.Order
		wantErr error
	}{
		{
			name: "valid CreateLedger",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{
							CreateLedger: &raftcmdpb.CreateLedgerOrder{},
						},
					},
				},
			},
		},
		{
			name: "null byte in CreateLedger name",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "ledger\x00evil",
						Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{
							CreateLedger: &raftcmdpb.CreateLedgerOrder{},
						},
					},
				},
			},
			wantErr: domain.ErrLedgerNameInvalidChar,
		},
		{
			name: "empty CreateLedger name",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "",
						Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{
							CreateLedger: &raftcmdpb.CreateLedgerOrder{},
						},
					},
				},
			},
			wantErr: domain.ErrLedgerNameRequired,
		},
		{
			name: "overlong CreateLedger name",
			order: &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: strings.Repeat("a", 65), Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
			}}},
			wantErr: domain.ErrLedgerNameTooLong,
		},
		{
			name: "reserved '_' ledger name rejected",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "_",
						Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{
							CreateLedger: &raftcmdpb.CreateLedgerOrder{},
						},
					},
				},
			},
			wantErr: validationCode("LEDGER_NAME_RESERVED_PREFIX"),
		},
		{
			// The guard covers every ledger-scoped order, not just CreateLedger.
			name: "reserved '_' rejected on Apply too",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "_",
						Payload: &raftcmdpb.LedgerScopedOrder_Apply{
							Apply: &raftcmdpb.LedgerApplyOrder{},
						},
					},
				},
			},
			wantErr: validationCode("LEDGER_NAME_RESERVED_PREFIX"),
		},
		{
			name: "reserved '_system' ledger name rejected",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "_system",
						Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{
							CreateLedger: &raftcmdpb.CreateLedgerOrder{},
						},
					},
				},
			},
			wantErr: validationCode("LEDGER_NAME_RESERVED_PREFIX"),
		},
		{
			// The guard covers every ledger-scoped order, not just CreateLedger.
			name: "reserved '_system' rejected on Apply too",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "_system",
						Payload: &raftcmdpb.LedgerScopedOrder_Apply{
							Apply: &raftcmdpb.LedgerApplyOrder{},
						},
					},
				},
			},
			wantErr: validationCode("LEDGER_NAME_RESERVED_PREFIX"),
		},
		{
			// The exact names "_" and "_system" are reserved; other names
			// that merely start with '_' remain
			// valid ledger names.
			name: "underscore-prefixed name is allowed",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "_internal",
						Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{
							CreateLedger: &raftcmdpb.CreateLedgerOrder{},
						},
					},
				},
			},
		},
		{
			name: "null byte in Apply ledger",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "bad\x00name",
						Payload: &raftcmdpb.LedgerScopedOrder_Apply{
							Apply: &raftcmdpb.LedgerApplyOrder{},
						},
					},
				},
			},
			wantErr: domain.ErrLedgerNameInvalidChar,
		},
		{
			name: "null byte in SaveNumscript ledger",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "ns\x00bad",
						Payload: &raftcmdpb.LedgerScopedOrder_SaveNumscript{
							SaveNumscript: &raftcmdpb.SaveNumscriptOrder{},
						},
					},
				},
			},
			wantErr: domain.ErrLedgerNameInvalidChar,
		},
		{
			name: "valid order without ledger (SetMaintenanceMode)",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_SystemScoped{
					SystemScoped: &raftcmdpb.SystemScopedOrder{
						Payload: &raftcmdpb.SystemScopedOrder_SetMaintenanceMode{
							SetMaintenanceMode: &raftcmdpb.SetMaintenanceModeOrder{},
						},
					},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := validateOrder(tt.order)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestValidateOrder_CreateIndexTarget covers the generated admission gate for
// IndexIDs the builder can backfill. ParseCanonical decodes unsupported IDs,
// so admission must reject them before they are persisted.
func TestValidateOrder_CreateIndexTarget(t *testing.T) {
	t.Parallel()

	createIndexOrder := func(id *commonpb.IndexID) *raftcmdpb.Order {
		return &raftcmdpb.Order{
			Type: &raftcmdpb.Order_LedgerScoped{
				LedgerScoped: &raftcmdpb.LedgerScopedOrder{
					Ledger: "l",
					Payload: &raftcmdpb.LedgerScopedOrder_Apply{
						Apply: &raftcmdpb.LedgerApplyOrder{
							Data: &raftcmdpb.LedgerApplyOrder_CreateIndex{
								CreateIndex: &raftcmdpb.CreateIndexOrder{Id: id},
							},
						},
					},
				},
			},
		}
	}

	tests := []struct {
		name    string
		id      *commonpb.IndexID
		wantErr error
	}{
		{name: "missing index ID is rejected", wantErr: validationCode("INDEX_TARGET_UNSUPPORTED")},
		{name: "missing index kind is rejected", id: &commonpb.IndexID{}, wantErr: validationCode("INDEX_TARGET_UNSUPPORTED")},
		{name: "nil metadata index is rejected", id: &commonpb.IndexID{Kind: &commonpb.IndexID_Metadata{}}, wantErr: validationCode("INDEX_TARGET_UNSUPPORTED")},
		{name: "unknown transaction builtin is rejected", id: indexes.TxBuiltinID(commonpb.TransactionBuiltinIndex(999)), wantErr: validationCode("INDEX_TARGET_UNSUPPORTED")},
		{
			name: "metadata index on ACCOUNT is valid",
			id:   indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_ACCOUNT, "color"),
		},
		{
			name: "metadata index on TRANSACTION is valid",
			id:   indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_TRANSACTION, "color"),
		},
		{
			name:    "metadata index on LEDGER is rejected",
			id:      indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_LEDGER, "color"),
			wantErr: validationCode("INDEX_TARGET_UNSUPPORTED"),
		},
		{
			name: "tx builtin index is valid",
			id:   indexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP),
		},
		{
			name: "account builtin ASSET is valid",
			id:   indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET),
		},
		{
			name:    "account builtin UNSPECIFIED is rejected",
			id:      indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_UNSPECIFIED),
			wantErr: validationCode("INDEX_TARGET_UNSUPPORTED"),
		},
		{
			name: "log builtin DATE is valid",
			id:   indexes.LogBuiltinID(commonpb.LogBuiltinIndex_LOG_BUILTIN_INDEX_DATE),
		},
		{
			name:    "log builtin UNSPECIFIED is rejected",
			id:      indexes.LogBuiltinID(commonpb.LogBuiltinIndex_LOG_BUILTIN_INDEX_UNSPECIFIED),
			wantErr: validationCode("INDEX_TARGET_UNSUPPORTED"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := validateOrder(createIndexOrder(tt.id))
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestValidateOrder_PreparedQueryPayload pins the regression flagged on
// PR #522: after moving `ledger` off `common.PreparedQuery` onto the
// wrapper, a Create with a valid wrapper ledger but a missing/empty
// `query` would otherwise reach the FSM and persist a nameless prepared
// query. The validator gate (mirrored on the FSM side) must reject these
// malformed payloads at admission.
func TestValidateOrder_PreparedQueryPayload(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		order   *raftcmdpb.Order
		wantErr error
	}{
		{
			name: "create rejects nil query",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
					Ledger: "l",
					Payload: &raftcmdpb.LedgerScopedOrder_CreatePreparedQuery{
						CreatePreparedQuery: &raftcmdpb.CreatePreparedQueryOrder{},
					},
				}},
			},
			wantErr: domain.ErrPreparedQueryRequired,
		},
		{
			name: "create rejects empty name",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
					Ledger: "l",
					Payload: &raftcmdpb.LedgerScopedOrder_CreatePreparedQuery{
						CreatePreparedQuery: &raftcmdpb.CreatePreparedQueryOrder{
							Query: &commonpb.PreparedQuery{}, // empty name
						},
					},
				}},
			},
			wantErr: domain.ErrPreparedQueryNameRequired,
		},
		{
			// EN-1504 blocker: QUERY_TARGET_AUDIT is a valid enum value a gRPC
			// caller can set, but the prepared-query executor cannot run it.
			// Admission must reject it before it is persisted.
			name: "create rejects non-executable AUDIT target",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
					Ledger: "l",
					Payload: &raftcmdpb.LedgerScopedOrder_CreatePreparedQuery{
						CreatePreparedQuery: &raftcmdpb.CreatePreparedQueryOrder{
							Query: &commonpb.PreparedQuery{
								Name:   "q",
								Target: commonpb.QueryTarget_QUERY_TARGET_AUDIT,
							},
						},
					},
				}},
			},
			wantErr: domain.ErrPreparedQueryTargetUnsupported,
		},
		{
			name: "update rejects empty name",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
					Ledger: "l",
					Payload: &raftcmdpb.LedgerScopedOrder_UpdatePreparedQuery{
						UpdatePreparedQuery: &raftcmdpb.UpdatePreparedQueryOrder{},
					},
				}},
			},
			wantErr: domain.ErrPreparedQueryNameRequired,
		},
		{
			name: "delete rejects empty name",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
					Ledger: "l",
					Payload: &raftcmdpb.LedgerScopedOrder_DeletePreparedQuery{
						DeletePreparedQuery: &raftcmdpb.DeletePreparedQueryOrder{},
					},
				}},
			},
			wantErr: domain.ErrPreparedQueryNameRequired,
		},
		{
			name: "create rejects name with control character",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
					Ledger: "l",
					Payload: &raftcmdpb.LedgerScopedOrder_CreatePreparedQuery{
						CreatePreparedQuery: &raftcmdpb.CreatePreparedQueryOrder{
							Query: &commonpb.PreparedQuery{Name: "bad\nname"},
						},
					},
				}},
			},
			wantErr: domain.ErrPreparedQueryNameInvalidChar,
		},
		{
			name: "delete rejects overlong name",
			order: &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "l", Payload: &raftcmdpb.LedgerScopedOrder_DeletePreparedQuery{DeletePreparedQuery: &raftcmdpb.DeletePreparedQueryOrder{Name: strings.Repeat("q", 257)}},
			}}},
			wantErr: domain.ErrPreparedQueryNameTooLong,
		},
		{
			name: "create accepts a well-formed name",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
					Ledger: "l",
					Payload: &raftcmdpb.LedgerScopedOrder_CreatePreparedQuery{
						CreatePreparedQuery: &raftcmdpb.CreatePreparedQueryOrder{
							Query: &commonpb.PreparedQuery{Name: "ok", Target: commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS},
						},
					},
				}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := validateOrder(tt.order)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestValidateOrder_MetadataKeys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		order   *raftcmdpb.Order
		wantErr error
	}{
		{
			name: "valid metadata in CreateTransaction",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_Apply{
							Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
								CreateTransaction: &raftcmdpb.CreateTransactionOrder{
									// Content source required so the LedgerApplyOrder
									// input hook does not reject the order
									// before metadata is even looked at.
									Postings: []*commonpb.Posting{{
										Source:      "world",
										Destination: "users:alice",
										Amount:      commonpb.NewUint256FromUint64(1),
										Asset:       "USD",
									}},
									Metadata: map[string]*commonpb.MetadataValue{
										"category": {Type: &commonpb.MetadataValue_StringValue{StringValue: "test"}},
									},
								},
							},
							},
						},
					},
				},
			},
		},
		{
			name: "null byte in CreateTransaction metadata key",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_Apply{
							Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
								CreateTransaction: &raftcmdpb.CreateTransactionOrder{
									Postings: []*commonpb.Posting{{Source: "world", Destination: "users:alice", Asset: "USD", Amount: commonpb.NewUint256FromUint64(1)}},
									Metadata: map[string]*commonpb.MetadataValue{
										"bad\x00key": {Type: &commonpb.MetadataValue_StringValue{StringValue: "v"}},
									},
								},
							},
							},
						},
					},
				},
			},
			wantErr: domain.ErrMetadataKeyInvalidChar,
		},
		{
			name: "null byte in SaveLedgerMetadata key",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_SaveLedgerMetadata{
							SaveLedgerMetadata: &raftcmdpb.SaveLedgerMetadataOrder{Metadata: map[string]*commonpb.MetadataValue{
								"bad\x00key": {Type: &commonpb.MetadataValue_StringValue{StringValue: "v"}},
							},
							},
						},
					},
				},
			},
			wantErr: domain.ErrMetadataKeyInvalidChar,
		},
		{
			name: "empty metadata key in DeleteMetadata",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_Apply{
							Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_DeleteMetadata{
								DeleteMetadata: &raftcmdpb.DeleteMetadataOrder{Key: ""},
							},
							},
						},
					},
				},
			},
			wantErr: domain.ErrMetadataKeyEmpty,
		},
		{
			name: "null byte in account metadata key",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_Apply{
							Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
								CreateTransaction: &raftcmdpb.CreateTransactionOrder{
									Postings: []*commonpb.Posting{{Source: "world", Destination: "users:alice", Asset: "USD", Amount: commonpb.NewUint256FromUint64(1)}},
									AccountMetadata: map[string]*commonpb.MetadataMap{
										"users:001": {
											Values: map[string]*commonpb.MetadataValue{
												"bad\x00key": {Type: &commonpb.MetadataValue_StringValue{StringValue: "v"}},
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
			wantErr: domain.ErrMetadataKeyInvalidChar,
		},
		// #322: revert orders silently bypassed validateApplyMetadataKeys
		// (no case for LedgerApplyOrder_RevertTransaction). A client could
		// thus ship empty / NUL-bearing keys directly into the canonical
		// Pebble layout via the revert log.
		{
			name: "null byte in RevertTransaction metadata key",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_Apply{
							Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{
								RevertTransaction: &raftcmdpb.RevertTransactionOrder{
									TransactionId: 1,
									Metadata: map[string]*commonpb.MetadataValue{
										"bad\x00key": {Type: &commonpb.MetadataValue_StringValue{StringValue: "v"}},
									},
								},
							},
							},
						},
					},
				},
			},
			wantErr: domain.ErrMetadataKeyInvalidChar,
		},
		{
			name: "empty metadata key in RevertTransaction",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_Apply{
							Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{
								RevertTransaction: &raftcmdpb.RevertTransactionOrder{
									TransactionId: 1,
									Metadata: map[string]*commonpb.MetadataValue{
										"": {Type: &commonpb.MetadataValue_StringValue{StringValue: "v"}},
									},
								},
							},
							},
						},
					},
				},
			},
			wantErr: domain.ErrMetadataKeyEmpty,
		},
		{
			name: "valid metadata in RevertTransaction",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_Apply{
							Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{
								RevertTransaction: &raftcmdpb.RevertTransactionOrder{
									TransactionId: 1,
									Metadata: map[string]*commonpb.MetadataValue{
										"reason": {Type: &commonpb.MetadataValue_StringValue{StringValue: "wrong amount"}},
									},
								},
							},
							},
						},
					},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := validateOrder(tt.order)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestValidateOrder_MetadataValues(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		order   *raftcmdpb.Order
		wantErr error
	}{
		{
			name: "null byte in CreateTransaction metadata value",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_Apply{
							Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
								CreateTransaction: &raftcmdpb.CreateTransactionOrder{
									Postings: []*commonpb.Posting{{Source: "world", Destination: "users:alice", Asset: "USD", Amount: commonpb.NewUint256FromUint64(1)}},
									Metadata: map[string]*commonpb.MetadataValue{
										"category": commonpb.NewStringValue("safe\x00poison"),
									},
								},
							},
							},
						},
					},
				},
			},
			wantErr: domain.ErrMetadataValueContainsNullByte,
		},
		{
			name: "null byte in CreateTransaction account metadata value",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_Apply{
							Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
								CreateTransaction: &raftcmdpb.CreateTransactionOrder{
									Postings: []*commonpb.Posting{{Source: "world", Destination: "users:alice", Asset: "USD", Amount: commonpb.NewUint256FromUint64(1)}},
									AccountMetadata: map[string]*commonpb.MetadataMap{
										"users:001": {
											Values: map[string]*commonpb.MetadataValue{
												"role": commonpb.NewStringValue("admin\x00poison"),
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
			wantErr: domain.ErrMetadataValueContainsNullByte,
		},
		{
			name: "null byte in AddMetadata null original",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_Apply{
							Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddMetadata{
								AddMetadata: &raftcmdpb.SaveMetadataOrder{
									Metadata: map[string]*commonpb.MetadataValue{
										"score": commonpb.NewNullValue("not\x00numeric"),
									},
								},
							},
							},
						},
					},
				},
			},
			wantErr: domain.ErrMetadataValueContainsNullByte,
		},
		{
			name: "null byte in RevertTransaction metadata value",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_Apply{
							Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{
								RevertTransaction: &raftcmdpb.RevertTransactionOrder{
									TransactionId: 1,
									Metadata: map[string]*commonpb.MetadataValue{
										"reason": commonpb.NewStringValue("bad\x00reason"),
									},
								},
							},
							},
						},
					},
				},
			},
			wantErr: domain.ErrMetadataValueContainsNullByte,
		},
		{
			name: "null byte in SaveLedgerMetadata value",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_SaveLedgerMetadata{
							SaveLedgerMetadata: &raftcmdpb.SaveLedgerMetadataOrder{Metadata: map[string]*commonpb.MetadataValue{
								"region": commonpb.NewStringValue("eu\x00west"),
							},
							},
						},
					},
				},
			},
			wantErr: domain.ErrMetadataValueContainsNullByte,
		},
		{
			name: "null byte in MirrorIngest created transaction metadata value",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_MirrorIngest{
							MirrorIngest: &raftcmdpb.MirrorIngestOrder{Entry: &raftcmdpb.MirrorLogEntry{
								Data: &raftcmdpb.MirrorLogEntry_CreatedTransaction{
									CreatedTransaction: &raftcmdpb.MirrorCreatedTransaction{
										Metadata: map[string]*commonpb.MetadataValue{
											"category": commonpb.NewStringValue("safe\x00poison"),
										},
									},
								},
							},
							},
						},
					},
				},
			},
			wantErr: domain.ErrMetadataValueContainsNullByte,
		},
		{
			name: "null byte in MirrorIngest account metadata value",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_MirrorIngest{
							MirrorIngest: &raftcmdpb.MirrorIngestOrder{Entry: &raftcmdpb.MirrorLogEntry{
								Data: &raftcmdpb.MirrorLogEntry_CreatedTransaction{
									CreatedTransaction: &raftcmdpb.MirrorCreatedTransaction{
										AccountMetadata: map[string]*commonpb.MetadataMap{
											"users:001": {
												Values: map[string]*commonpb.MetadataValue{
													"role": commonpb.NewStringValue("admin\x00poison"),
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
			},
			wantErr: domain.ErrMetadataValueContainsNullByte,
		},
		{
			name: "null byte in MirrorIngest saved metadata value",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_MirrorIngest{
							MirrorIngest: &raftcmdpb.MirrorIngestOrder{Entry: &raftcmdpb.MirrorLogEntry{
								Data: &raftcmdpb.MirrorLogEntry_SavedMetadata{
									SavedMetadata: &raftcmdpb.MirrorSavedMetadata{
										Metadata: map[string]*commonpb.MetadataValue{
											"status": commonpb.NewStringValue("active\x00poison"),
										},
									},
								},
							},
							},
						},
					},
				},
			},
			wantErr: domain.ErrMetadataValueContainsNullByte,
		},
		{
			name: "null byte in MirrorIngest reverted transaction metadata value",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_MirrorIngest{
							MirrorIngest: &raftcmdpb.MirrorIngestOrder{Entry: &raftcmdpb.MirrorLogEntry{
								Data: &raftcmdpb.MirrorLogEntry_RevertedTransaction{
									RevertedTransaction: &raftcmdpb.MirrorRevertedTransaction{
										Metadata: map[string]*commonpb.MetadataValue{
											"reason": commonpb.NewStringValue("bad\x00reason"),
										},
									},
								},
							},
							},
						},
					},
				},
			},
			wantErr: domain.ErrMetadataValueContainsNullByte,
		},
		{
			name: "valid typed metadata values",
			order: &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_Apply{
							Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddMetadata{
								AddMetadata: &raftcmdpb.SaveMetadataOrder{
									Metadata: map[string]*commonpb.MetadataValue{
										"name":   commonpb.NewStringValue("alice"),
										"age":    commonpb.NewIntValue(42),
										"active": commonpb.NewBoolValue(true),
									},
								},
							},
							},
						},
					},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := validateOrder(tt.order)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestValidateOrderContent exercises the structural well-formedness gate
// added in #452: a CreateTransaction must declare at least one content
// source, and explicit postings cannot be combined with a script.
func TestValidateOrderContent(t *testing.T) {
	t.Parallel()

	posting := &commonpb.Posting{
		Source:      "world",
		Destination: "users:alice",
		Amount:      commonpb.NewUint256FromUint64(1),
		Asset:       "USD",
	}

	tests := []struct {
		name    string
		ct      *raftcmdpb.CreateTransactionOrder
		wantErr error
	}{
		{
			name:    "fully empty payload",
			ct:      &raftcmdpb.CreateTransactionOrder{},
			wantErr: domain.ErrEmptyTransaction,
		},
		{
			name: "empty inline script",
			ct: &raftcmdpb.CreateTransactionOrder{
				Script: &commonpb.Script{Plain: ""},
			},
			wantErr: domain.ErrEmptyTransaction,
		},
		{
			name: "metadata only, no content source",
			ct: &raftcmdpb.CreateTransactionOrder{
				Metadata: map[string]*commonpb.MetadataValue{"k": commonpb.NewStringValue("v")},
			},
			wantErr: domain.ErrEmptyTransaction,
		},
		{
			name: "postings + inline script",
			ct: &raftcmdpb.CreateTransactionOrder{
				Postings: []*commonpb.Posting{posting},
				Script:   &commonpb.Script{Plain: "send [USD 1] (source = @world destination = @a)"},
			},
			wantErr: domain.ErrPostingsAndScriptConflict,
		},
		{
			name: "content conflict precedes invalid posting",
			ct: &raftcmdpb.CreateTransactionOrder{
				Postings: []*commonpb.Posting{{}},
				Script:   &commonpb.Script{Plain: "send [USD 1] (source = @world destination = @a)"},
			},
			wantErr: domain.ErrPostingsAndScriptConflict,
		},
		{
			name: "reference length precedes invalid posting",
			ct: &raftcmdpb.CreateTransactionOrder{
				Postings:  []*commonpb.Posting{{}},
				Reference: strings.Repeat("r", domain.MaxTransactionReferenceLength+1),
			},
			wantErr: domain.ErrTransactionReferenceTooLong,
		},
		{
			name: "postings + scriptReference",
			ct: &raftcmdpb.CreateTransactionOrder{
				Postings:           []*commonpb.Posting{posting},
				NumscriptReference: &raftcmdpb.NumscriptReference{Name: "payment", Version: "1.0.0"},
			},
			wantErr: domain.ErrPostingsAndScriptConflict,
		},
		{
			name: "postings only",
			ct: &raftcmdpb.CreateTransactionOrder{
				Postings: []*commonpb.Posting{posting},
			},
		},
		{
			name: "posting without amount",
			ct: &raftcmdpb.CreateTransactionOrder{
				Postings: []*commonpb.Posting{{Source: "world", Destination: "users:alice", Asset: "USD"}},
			},
			wantErr: validationCode("POSTING_AMOUNT_REQUIRED"),
		},
		{
			name: "posting without source",
			ct: &raftcmdpb.CreateTransactionOrder{
				Postings: []*commonpb.Posting{{Destination: "users:alice", Asset: "USD", Amount: commonpb.NewUint256FromUint64(1)}},
			},
			wantErr: domain.ErrAccountAddressEmpty,
		},
		{
			name: "posting without destination",
			ct: &raftcmdpb.CreateTransactionOrder{
				Postings: []*commonpb.Posting{{Source: "world", Asset: "USD", Amount: commonpb.NewUint256FromUint64(1)}},
			},
			wantErr: domain.ErrAccountAddressEmpty,
		},
		{
			name: "posting without asset",
			ct: &raftcmdpb.CreateTransactionOrder{
				Postings: []*commonpb.Posting{{Source: "world", Destination: "users:alice", Amount: commonpb.NewUint256FromUint64(1)}},
			},
			wantErr: domain.ErrAssetInvalid,
		},
		{
			name: "posting with malformed source",
			ct: &raftcmdpb.CreateTransactionOrder{
				Postings: []*commonpb.Posting{{Source: "bad source", Destination: "users:alice", Asset: "USD", Amount: commonpb.NewUint256FromUint64(1)}},
			},
			wantErr: domain.ErrAccountAddressInvalidChar,
		},
		{
			name: "posting with malformed asset",
			ct: &raftcmdpb.CreateTransactionOrder{
				Postings: []*commonpb.Posting{{Source: "world", Destination: "users:alice", Asset: "usd", Amount: commonpb.NewUint256FromUint64(1)}},
			},
			wantErr: domain.ErrAssetInvalid,
		},
		{
			name: "second posting without amount",
			ct: &raftcmdpb.CreateTransactionOrder{
				Postings: []*commonpb.Posting{posting, {Source: "world", Destination: "users:alice", Asset: "USD"}},
			},
			wantErr: validationCode("POSTING_AMOUNT_REQUIRED"),
		},
		{
			name: "first posting shape precedes second posting presence",
			ct: &raftcmdpb.CreateTransactionOrder{
				Postings: []*commonpb.Posting{
					{Source: "bad source", Destination: "users:alice", Asset: "USD", Amount: commonpb.NewUint256FromUint64(1)},
					{Source: "world", Destination: "users:alice", Asset: "USD"},
				},
			},
			wantErr: domain.ErrAccountAddressInvalidChar,
		},
		{
			name: "posting with explicit zero amount",
			ct: &raftcmdpb.CreateTransactionOrder{
				Postings: []*commonpb.Posting{{Source: "world", Destination: "users:alice", Asset: "USD", Amount: &commonpb.Uint256{}}},
			},
		},
		{
			name: "inline script only",
			ct: &raftcmdpb.CreateTransactionOrder{
				Script: &commonpb.Script{Plain: "send [USD 1] (source = @world destination = @a)"},
			},
		},
		{
			name: "scriptReference only",
			ct: &raftcmdpb.CreateTransactionOrder{
				NumscriptReference: &raftcmdpb.NumscriptReference{Name: "payment", Version: "1.0.0"},
			},
		},
		{
			name: "empty scriptReference (no name)",
			ct: &raftcmdpb.CreateTransactionOrder{
				NumscriptReference: &raftcmdpb.NumscriptReference{},
			},
			wantErr: domain.ErrEmptyTransaction,
		},
		{
			name: "scriptReference with vars but no name",
			ct: &raftcmdpb.CreateTransactionOrder{
				NumscriptReference: &raftcmdpb.NumscriptReference{Vars: map[string]string{"k": "v"}},
			},
			wantErr: domain.ErrEmptyTransaction,
		},
		{
			name: "postings + empty scriptReference (nameless)",
			ct: &raftcmdpb.CreateTransactionOrder{
				Postings:           []*commonpb.Posting{posting},
				NumscriptReference: &raftcmdpb.NumscriptReference{},
			},
			wantErr: domain.ErrPostingsAndScriptConflict,
		},
		{
			name: "postings + scriptReference with vars but no name",
			ct: &raftcmdpb.CreateTransactionOrder{
				Postings:           []*commonpb.Posting{posting},
				NumscriptReference: &raftcmdpb.NumscriptReference{Vars: map[string]string{"k": "v"}},
			},
			wantErr: domain.ErrPostingsAndScriptConflict,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			order := &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_Apply{
							Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
								CreateTransaction: tt.ct,
							},
							},
						},
					},
				},
			}

			err := validateOrder(order)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestValidateOrder_MirrorIAMRegion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		src     *commonpb.MirrorSourceConfig
		wantErr error
		wantMsg string
	}{
		{
			name:    "no mirror source",
			wantErr: ErrMirrorModeRequiresSource,
		},
		{
			name: "postgres mirror without IAM auth",
			src: &commonpb.MirrorSourceConfig{Type: &commonpb.MirrorSourceConfig_Postgres{
				Postgres: &commonpb.PostgresMirrorSourceConfig{Dsn: "postgres://user:pass@host:5432/db"}, // #nosec G101 -- Synthetic fixture values used to test parsing or redaction.
			}},
		},
		{
			name: "non-IAM malformed PostgreSQL options reach source construction",
			src: &commonpb.MirrorSourceConfig{Type: &commonpb.MirrorSourceConfig_Postgres{
				Postgres: &commonpb.PostgresMirrorSourceConfig{
					Dsn: "postgres://user@localhost/ledger?password=MIRROR_ADMISSION_SECRET&connect_timeout=invalid",
				},
			}},
		},
		{
			name: "postgres mirror with IAM auth and region",
			src: &commonpb.MirrorSourceConfig{Type: &commonpb.MirrorSourceConfig_Postgres{
				Postgres: &commonpb.PostgresMirrorSourceConfig{
					Dsn:        "postgres://iam-user@host:5432/db?sslmode=require",
					AwsIamAuth: &commonpb.PostgresAwsIamAuth{Region: "eu-west-1"},
				},
			}},
		},
		{
			name: "postgres mirror with IAM auth missing region rejected at admission",
			src: &commonpb.MirrorSourceConfig{Type: &commonpb.MirrorSourceConfig_Postgres{
				Postgres: &commonpb.PostgresMirrorSourceConfig{
					Dsn:        "postgres://iam-user@host:5432/db?sslmode=require",
					AwsIamAuth: &commonpb.PostgresAwsIamAuth{Region: ""},
				},
			}},
			wantErr: validationCode("MIRROR_IAM_REGION_REQUIRED"),
		},
		{
			name: "postgres mirror IAM TLS policy belongs to source construction",
			src: &commonpb.MirrorSourceConfig{Type: &commonpb.MirrorSourceConfig_Postgres{
				Postgres: &commonpb.PostgresMirrorSourceConfig{
					Dsn:        "postgres://iam-user@host:5432/db?sslmode=disable",
					AwsIamAuth: &commonpb.PostgresAwsIamAuth{Region: "eu-west-1"},
				},
			}},
		},
		{
			name: "postgres mirror IAM missing sslmode reaches source construction",
			src: &commonpb.MirrorSourceConfig{Type: &commonpb.MirrorSourceConfig_Postgres{
				Postgres: &commonpb.PostgresMirrorSourceConfig{
					Dsn:        "postgres://iam-user@host:5432/db",
					AwsIamAuth: &commonpb.PostgresAwsIamAuth{Region: "eu-west-1"},
				},
			}},
		},
		{
			name: "postgres mirror with IAM auth on libpq keyword=value DSN rejected at admission",
			src: &commonpb.MirrorSourceConfig{Type: &commonpb.MirrorSourceConfig_Postgres{
				Postgres: &commonpb.PostgresMirrorSourceConfig{
					Dsn:        `host=db.example.com user=iam-user dbname=ledger sslmode=require`,
					AwsIamAuth: &commonpb.PostgresAwsIamAuth{Region: "eu-west-1"},
				},
			}},
			wantErr: validationCode("MIRROR_POSTGRES_URL_INVALID"),
		},
		{
			name: "http mirror source unaffected",
			src: &commonpb.MirrorSourceConfig{Type: &commonpb.MirrorSourceConfig_Http{
				Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: "http://v2:3068"},
			}},
		},
		{
			name: "valid rewrite rules accepted",
			src: &commonpb.MirrorSourceConfig{
				Type: &commonpb.MirrorSourceConfig_Http{
					Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: "http://v2:3068"},
				},
				RewriteRules: []*commonpb.MirrorRewriteRule{
					anyRuleRewriteAddress(":worker:\\d+", ""),
					createdRuleSetMetadata(`log.metadata["type"].string_value == "payout"`, "category", "external", true),
				},
			},
		},
		{
			name: "unset scope rejected at admission",
			src: &commonpb.MirrorSourceConfig{
				Type: &commonpb.MirrorSourceConfig_Http{
					Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: "http://v2:3068"},
				},
				RewriteRules: []*commonpb.MirrorRewriteRule{
					{Stop: true},
				},
			},
			wantErr: ErrMirrorRewriteRuleInvalid,
		},
		{
			name: "invalid cel expression rejected at admission",
			src: &commonpb.MirrorSourceConfig{
				Type: &commonpb.MirrorSourceConfig_Http{
					Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: "http://v2:3068"},
				},
				RewriteRules: []*commonpb.MirrorRewriteRule{
					anyRuleWithMatch(`this is not valid cel`),
				},
			},
			wantErr: ErrMirrorRewriteRuleInvalid,
		},
		{
			name: "non-boolean match rejected at admission",
			src: &commonpb.MirrorSourceConfig{
				Type: &commonpb.MirrorSourceConfig_Http{
					Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: "http://v2:3068"},
				},
				RewriteRules: []*commonpb.MirrorRewriteRule{
					anyRuleWithMatch(`"a string"`),
				},
			},
			wantErr: ErrMirrorRewriteRuleInvalid,
		},
		{
			name: "invalid literal regex pattern rejected at admission",
			src: &commonpb.MirrorSourceConfig{
				Type: &commonpb.MirrorSourceConfig_Http{
					Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: "http://v2:3068"},
				},
				RewriteRules: []*commonpb.MirrorRewriteRule{
					anyRuleRewriteAddress("(", ""),
				},
			},
			wantErr: ErrMirrorRewriteRuleInvalid,
		},
		{
			name: "invalid literal metadata key rejected at admission",
			src: &commonpb.MirrorSourceConfig{
				Type: &commonpb.MirrorSourceConfig_Http{
					Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: "http://v2:3068"},
				},
				RewriteRules: []*commonpb.MirrorRewriteRule{
					createdRuleSetMetadata("", "bad key", "v", false),
				},
			},
			wantErr: ErrMirrorRewriteRuleInvalid,
		},
		{
			name: "valid asset mappings accepted",
			src: &commonpb.MirrorSourceConfig{
				Type: &commonpb.MirrorSourceConfig_Http{
					Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: "http://v2:3068"},
				},
				AssetMappings: []*commonpb.MirrorAssetMapping{
					{SourceAsset: "USDT_ETHEREUM/6", Asset: "USDT/6", Color: "ETHEREUM"},
					{SourceAsset: "USD/0", Asset: "USD"},
				},
			},
		},
		{
			name: "duplicate asset mapping source rejected at admission",
			src: &commonpb.MirrorSourceConfig{
				Type: &commonpb.MirrorSourceConfig_Http{
					Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: "http://v2:3068"},
				},
				AssetMappings: []*commonpb.MirrorAssetMapping{
					{SourceAsset: "USD/0", Asset: "USD"},
					{SourceAsset: "USD/0", Asset: "USDZERO"},
				},
			},
			wantErr: ErrMirrorAssetMappingInvalid,
			wantMsg: `mirrorSource.assetMappings[1]: duplicate sourceAsset "USD/0"`,
		},
		{
			name: "asset mapping to an invalid v3 asset rejected at admission",
			src: &commonpb.MirrorSourceConfig{
				Type: &commonpb.MirrorSourceConfig_Http{
					Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: "http://v2:3068"},
				},
				AssetMappings: []*commonpb.MirrorAssetMapping{
					{SourceAsset: "USDT_ETHEREUM/6", Asset: "USDT_ETHEREUM/6"},
				},
			},
			wantErr: ErrMirrorAssetMappingInvalid,
		},
		{
			name: "asset mappings sharing a target rejected at admission",
			src: &commonpb.MirrorSourceConfig{
				Type: &commonpb.MirrorSourceConfig_Http{
					Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: "http://v2:3068"},
				},
				AssetMappings: []*commonpb.MirrorAssetMapping{
					{SourceAsset: "USD/0", Asset: "USD"},
					{SourceAsset: "USD/00", Asset: "USD"},
				},
			},
			wantErr: ErrMirrorAssetMappingInvalid,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			order := &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{
							CreateLedger: &raftcmdpb.CreateLedgerOrder{
								Mode:         commonpb.LedgerMode_LEDGER_MODE_MIRROR,
								MirrorSource: tt.src,
							},
						},
					},
				},
			}

			err := validateOrder(order)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				if tt.wantMsg != "" {
					require.EqualError(t, err, tt.wantMsg)
					var describable domain.Describable
					require.ErrorAs(t, err, &describable)
					public, _, _ := domain.PublicErrorDetails(describable)
					require.Equal(t, tt.wantMsg, public)
				}
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestValidateOrder_RejectsInvalidPostingColor guards the admission-side color
// validation that runs BEFORE preload extraction. A malformed Color value
// (lowercase, NUL byte, oversize) would otherwise reach addVolumeNeed and
// materialize a corrupted cache key before the FSM rejected the order.
func TestValidateOrder_RejectsInvalidPostingColor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		color string
		want  error
	}{
		{name: "empty color (uncolored bucket)", color: ""},
		{name: "valid uppercase color", color: "GRANTS"},
		{name: "lowercase rejected", color: "grants", want: domain.ErrColorInvalid},
		{name: "embedded NUL rejected", color: "A\x00B", want: domain.ErrColorInvalid},
		{name: "mixed-case rejected", color: "Grants", want: domain.ErrColorInvalid},
		{name: "trailing newline rejected", color: "A\n", want: domain.ErrColorInvalid},
		{name: "oversize wins over invalid characters", color: strings.Repeat("a", 33), want: domain.ErrColorTooLong},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			order := &raftcmdpb.Order{
				Type: &raftcmdpb.Order_LedgerScoped{
					LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: "default",
						Payload: &raftcmdpb.LedgerScopedOrder_Apply{
							Apply: &raftcmdpb.LedgerApplyOrder{
								Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
									CreateTransaction: &raftcmdpb.CreateTransactionOrder{
										Postings: []*commonpb.Posting{
											commonpb.NewColoredPosting("world", "users:alice", "USD/2", tt.color, big.NewInt(100)),
										},
									},
								},
							},
						},
					},
				},
			}

			err := validateOrder(order)
			if tt.want != nil {
				require.ErrorIs(t, err, tt.want)
				var fieldErr *proto.FieldError
				require.ErrorAs(t, err, &fieldErr)
				require.Equal(t, "color", fieldErr.Path)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestValidateOrder_PostingPublicMessagesMatchDomainErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		change  func(*commonpb.Posting)
		want    error
		message string
	}{
		{"empty source", func(p *commonpb.Posting) { p.Source = "" }, domain.ErrAccountAddressEmpty, "account address empty"},
		{"long destination", func(p *commonpb.Posting) { p.Destination = strings.Repeat("a", 257) }, domain.ErrAccountAddressTooLong, "account address too long"},
		{"invalid character", func(p *commonpb.Posting) { p.Source = "users:alice/" }, domain.ErrAccountAddressInvalidChar, "account address invalid char"},
		{"empty segment", func(p *commonpb.Posting) { p.Source = "users::alice" }, domain.ErrAccountAddressEmptySegment, "account address empty segment"},
		{"invalid asset", func(p *commonpb.Posting) { p.Asset = "usd" }, domain.ErrAssetInvalid, "asset invalid"},
		{"invalid color", func(p *commonpb.Posting) { p.Color = "red" }, domain.ErrColorInvalid, "color invalid"},
		{"long color", func(p *commonpb.Posting) { p.Color = strings.Repeat("A", 33) }, domain.ErrColorTooLong, "color too long"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			posting := commonpb.NewColoredPosting("world", "users:alice", "USD/2", "", big.NewInt(100))
			tt.change(posting)
			order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "default",
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{
						Postings: []*commonpb.Posting{posting},
					}},
				}},
			}}}

			err := validateOrder(order)
			require.ErrorIs(t, err, tt.want)
			var describable domain.Describable
			require.ErrorAs(t, err, &describable)
			message, _, overridden := domain.PublicErrorDetails(describable)
			require.True(t, overridden)
			require.Equal(t, tt.message, message)
		})
	}
}

// Admission never resolves driver defaults from the local environment; the
// runtime regression TestBuildPgxPoolConfig_IAMRejectsDSNWithoutExplicitSSLMode
// independently guards the IAM TLS boundary before credentials are installed.
func TestValidateOrder_MirrorIAMDoesNotReadPGSSLMODE(t *testing.T) {
	for _, mode := range []string{"require", "disable", "invalid"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("PGSSLMODE", mode)
			order := postgresURLOrder("postgres://iam-user@host:5432/db")
			order.GetLedgerScoped().GetCreateLedger().GetMirrorSource().GetPostgres().AwsIamAuth = &commonpb.PostgresAwsIamAuth{Region: "eu-west-1"}
			require.NoError(t, validateOrder(order))
		})
	}
}

// TestValidateOrderSigningKey pins EN-1515: admission validates each public
// key against its selected algorithm before the FSM stores the length-framed
// row. A raw gRPC client cannot bypass the Ed25519 key-length requirement.
func TestValidateOrderSigningKey(t *testing.T) {
	t.Parallel()

	registerOrder := func(pub []byte) *raftcmdpb.Order {
		return &raftcmdpb.Order{
			Type: &raftcmdpb.Order_SystemScoped{
				SystemScoped: &raftcmdpb.SystemScopedOrder{
					Payload: &raftcmdpb.SystemScopedOrder_RegisterSigningKey{
						RegisterSigningKey: &raftcmdpb.RegisterSigningKeyOrder{
							KeyId:     "k1",
							PublicKey: pub,
						},
					},
				},
			},
		}
	}

	tests := []struct {
		name    string
		order   *raftcmdpb.Order
		wantErr error
	}{
		{
			name:  "valid 32-byte public key",
			order: registerOrder(bytes.Repeat([]byte{0x11}, 32)),
		},
		{
			name: "unknown algorithm rejected before Raft",
			order: func() *raftcmdpb.Order {
				order := registerOrder(bytes.Repeat([]byte{0x11}, 32))
				order.GetSystemScoped().GetRegisterSigningKey().Algorithm = signaturepb.Algorithm(1)

				return order
			}(),
			wantErr: ErrSigningAlgorithmUnsupported,
		},
		{
			name:    "nil public key rejected",
			order:   registerOrder(nil),
			wantErr: validationCode("SIGNING_KEY_INVALID_LENGTH"),
		},
		{
			name:    "31-byte public key rejected",
			order:   registerOrder(bytes.Repeat([]byte{0x11}, 31)),
			wantErr: validationCode("SIGNING_KEY_INVALID_LENGTH"),
		},
		{
			name:    "33-byte public key rejected",
			order:   registerOrder(bytes.Repeat([]byte{0x11}, 33)),
			wantErr: validationCode("SIGNING_KEY_INVALID_LENGTH"),
		},
		{
			name:  "unrelated order is ignored",
			order: &raftcmdpb.Order{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := validateOrder(tt.order)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestValidateOrder_PreparedQueryRejectsLogIdWithoutCondition pins that
// admission refuses a logId leaf with no range on both create and update,
// at the top level and nested under a combinator. The FSM gate deliberately
// does not (see domain.ValidateFilterAdmissionShape).
func TestValidateOrder_PreparedQueryRejectsLogIdWithoutCondition(t *testing.T) {
	t.Parallel()

	bare := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LogId{LogId: &commonpb.LogIdCondition{}}}
	nested := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Not{Not: &commonpb.NotFilter{
		Filter: &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Or{Or: &commonpb.OrFilter{
			Filters: []*commonpb.QueryFilter{bare},
		}}},
	}}}

	for name, filter := range map[string]*commonpb.QueryFilter{"bare": bare, "nested": nested} {
		create := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: "l", Payload: &raftcmdpb.LedgerScopedOrder_CreatePreparedQuery{
				CreatePreparedQuery: &raftcmdpb.CreatePreparedQueryOrder{Query: &commonpb.PreparedQuery{
					Name: "q", Target: commonpb.QueryTarget_QUERY_TARGET_LOGS, Filter: filter,
				}},
			},
		}}}
		require.ErrorContains(t, validateOrder(create), "logId condition has no value", "create %s", name)
		require.ErrorContains(t, create.ValidateInput(), "logId condition has no value", "generated create %s", name)

		update := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: "l", Payload: &raftcmdpb.LedgerScopedOrder_UpdatePreparedQuery{
				UpdatePreparedQuery: &raftcmdpb.UpdatePreparedQueryOrder{Name: "q", Filter: filter, Target: commonpb.QueryTarget_QUERY_TARGET_LOGS},
			},
		}}}
		require.ErrorContains(t, validateOrder(update), "logId condition has no value", "update %s", name)
		require.ErrorContains(t, update.ValidateInput(), "logId condition has no value", "generated update %s", name)
	}
}

// TestValidateOrder_PreparedQueryRejectsNonTextualParamName pins that admission
// refuses a parameter name the textual grammar cannot read back, on create and
// update, for each condition kind that carries one.
func TestValidateOrder_PreparedQueryRejectsNonTextualParamName(t *testing.T) {
	t.Parallel()

	bad := "n or reverted == true"
	filters := map[string]*commonpb.QueryFilter{
		"uint range": {Filter: &commonpb.QueryFilter_BuiltinUint{BuiltinUint: &commonpb.BuiltinUintCondition{
			Field: commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ID,
			Cond:  &commonpb.UintCondition{ParamMin: bad},
		}}},
		"reference": {Filter: &commonpb.QueryFilter_Reference{Reference: &commonpb.ReferenceCondition{
			Cond: &commonpb.StringCondition{Value: &commonpb.StringCondition_Param{Param: bad}},
		}}},
		"empty string param": {Filter: &commonpb.QueryFilter_Reference{Reference: &commonpb.ReferenceCondition{
			Cond: &commonpb.StringCondition{Value: &commonpb.StringCondition_Param{Param: ""}},
		}}},
		"empty bool param": {Filter: &commonpb.QueryFilter_Field{Field: &commonpb.FieldCondition{
			Field:     &commonpb.FieldRef{Metadata: "k"},
			Condition: &commonpb.FieldCondition_BoolCond{BoolCond: &commonpb.BoolCondition{Value: &commonpb.BoolCondition_Param{Param: ""}}},
		}}},
		"empty address param": {Filter: &commonpb.QueryFilter_Address{Address: &commonpb.AddressMatch{
			Match: &commonpb.AddressMatch_ParamExact{ParamExact: ""},
		}}},
	}

	for name, filter := range filters {
		create := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: "l", Payload: &raftcmdpb.LedgerScopedOrder_CreatePreparedQuery{
				CreatePreparedQuery: &raftcmdpb.CreatePreparedQueryOrder{Query: &commonpb.PreparedQuery{
					Name: "q", Target: commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, Filter: filter,
				}},
			},
		}}}
		require.ErrorContains(t, validateOrder(create), "must be an identifier", "create %s", name)

		update := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: "l", Payload: &raftcmdpb.LedgerScopedOrder_UpdatePreparedQuery{
				UpdatePreparedQuery: &raftcmdpb.UpdatePreparedQueryOrder{Name: "q", Filter: filter, Target: commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS},
			},
		}}}
		require.ErrorContains(t, validateOrder(update), "must be an identifier", "update %s", name)
	}

	ok := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: "l", Payload: &raftcmdpb.LedgerScopedOrder_CreatePreparedQuery{
			CreatePreparedQuery: &raftcmdpb.CreatePreparedQueryOrder{Query: &commonpb.PreparedQuery{
				Name: "q", Target: commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS,
				Filter: &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Reference{Reference: &commonpb.ReferenceCondition{
					Cond: &commonpb.StringCondition{Value: &commonpb.StringCondition_Param{Param: "ref_1"}},
				}}},
			}},
		},
	}}}
	require.NoError(t, validateOrder(ok))
}

func TestValidateOrder_PreparedQueryAcceptsKeywordParamName(t *testing.T) {
	t.Parallel()

	filter := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Address{Address: &commonpb.AddressMatch{
		Role:  commonpb.AddressRole_ADDRESS_ROLE_ANY,
		Match: &commonpb.AddressMatch_ParamExact{ParamExact: "address"},
	}}}
	create := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: "l", Payload: &raftcmdpb.LedgerScopedOrder_CreatePreparedQuery{
			CreatePreparedQuery: &raftcmdpb.CreatePreparedQueryOrder{Query: &commonpb.PreparedQuery{
				Name: "q", Target: commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, Filter: filter,
			}},
		},
	}}}
	wire, err := gproto.Marshal(create)
	require.NoError(t, err)
	var decoded raftcmdpb.Order
	require.NoError(t, gproto.Unmarshal(wire, &decoded))
	require.NoError(t, validateOrder(&decoded))
	require.Equal(t, "address", decoded.GetLedgerScoped().GetCreatePreparedQuery().GetQuery().GetFilter().GetAddress().GetParamExact())

	update := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: "l", Payload: &raftcmdpb.LedgerScopedOrder_UpdatePreparedQuery{
			UpdatePreparedQuery: &raftcmdpb.UpdatePreparedQueryOrder{Name: "q", Filter: filter, Target: commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS},
		},
	}}}
	require.NoError(t, validateOrder(update))
}

func TestValidateOrder_MirrorRejectsTransientAccountType(t *testing.T) {
	t.Parallel()

	source := &commonpb.MirrorSourceConfig{Type: &commonpb.MirrorSourceConfig_Http{
		Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: "http://v2:3068"},
	}}
	for _, tt := range []struct {
		name        string
		mode        commonpb.LedgerMode
		persistence commonpb.AccountTypePersistence
		wantErr     error
	}{
		{"mirror with transient type", commonpb.LedgerMode_LEDGER_MODE_MIRROR, commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT, ErrMirrorTransientAccountType},
		{"mirror with ephemeral type", commonpb.LedgerMode_LEDGER_MODE_MIRROR, commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, nil},
		{"mirror with normal type", commonpb.LedgerMode_LEDGER_MODE_MIRROR, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, nil},
		{"normal ledger with transient type", commonpb.LedgerMode_LEDGER_MODE_NORMAL, commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			create := &raftcmdpb.CreateLedgerOrder{
				Mode: tt.mode,
				AccountTypes: map[string]*commonpb.AccountType{
					"users":    {Pattern: "users:{id}"},
					"clearing": {Pattern: "clearing:{id}", Persistence: tt.persistence},
				},
			}
			if tt.mode == commonpb.LedgerMode_LEDGER_MODE_MIRROR {
				create.MirrorSource = source
			}
			err := validateOrder(&raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger:  "default",
				Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: create},
			}}})
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
