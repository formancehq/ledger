package check

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/application/check/auditreplay"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/policyrecord"
)

func (v *ledgerPolicyVerifier) compareSplitPolicies(ctx context.Context, reader dal.PebbleReader, audited dal.OrderedReader, attrs *attributes.Attributes, callback func(*servicepb.CheckStoreEvent)) error {
	if err := v.compareSplitProjection(ctx, reader, audited, attrs, policyrecord.Canonical, callback); err != nil {
		return fmt.Errorf("comparing canonical split ledger policies: %w", err)
	}
	if err := v.compareSplitProjection(ctx, reader, audited, attrs, policyrecord.Global, callback); err != nil {
		return fmt.Errorf("comparing global split ledger policies: %w", err)
	}

	return verifySplitPolicyOwners(ctx, reader)
}

func openPolicyOwners(reader dal.PebbleReader, projection policyrecord.Projection) (*primaryScan, error) {
	zone, sub := dal.ZoneAttributes, dal.SubAttrLedger
	if projection == policyrecord.Global {
		zone, sub = dal.ZoneGlobal, dal.SubGlobLedgerInfo
	}

	return openPrimaryScan(reader, []byte{zone, sub}, dal.ZonePrefixUpperBound(zone, sub))
}

func (v *ledgerPolicyVerifier) compareSplitProjection(ctx context.Context, reader dal.PebbleReader, audited dal.OrderedReader, attrs *attributes.Attributes, projection policyrecord.Projection, callback func(*servicepb.CheckStoreEvent)) (retErr error) {
	label := "canonical"
	if projection == policyrecord.Global {
		label = "global"
	}
	rows, err := openPolicyOwners(reader, projection)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()
	for valid := rows.First(); valid; valid = rows.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := rows.Key()
		name := string(key[2:])
		if projection == policyrecord.Global {
			name = string(bytes.TrimSuffix(key[2:], []byte{0}))
		}
		owner, err := policyrecord.OwnerKey(projection, name)
		if err != nil || !bytes.Equal(key, owner) {
			if projection == policyrecord.Canonical && name == "" {
				v.report(label, name, "unaudited ledger row", servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_UNAUDITED_LEDGER, callback)
			} else {
				v.report(label, name, "key encoding", servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_LEDGER_INFO_MISMATCH, callback)
			}

			continue
		}
		value, err := rows.ValueAndErr()
		if err != nil {
			return err
		}
		record, split, err := policyrecord.Decode(value)
		if err != nil {
			return fmt.Errorf("decoding %s policy for ledger %q: %w", label, name, err)
		}
		if !split {
			return fmt.Errorf("%s ledger %q has an unsplit policy under the fragmented storage schema", label, name)
		}
		expected, err := attrs.Ledger.Get(audited, []byte(name))
		if err != nil {
			return err
		}
		if err := v.compareSplitPolicyRow(ctx, reader, audited, projection, label, name, record, expected, callback); err != nil {
			return err
		}
	}
	if err := rows.Error(); err != nil {
		return err
	}
	expected, err := attrs.Ledger.NewOrderedStreamingIter(audited, nil)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, expected.Close()) }()
	for expected.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := string(expected.Entry().CanonicalKey)
		key, err := policyrecord.OwnerKey(projection, name)
		if err != nil {
			return err
		}
		if !rows.SeekGE(key) || !bytes.Equal(rows.Key(), key) {
			if err := rows.Error(); err != nil {
				return err
			}
			v.report(label, name, "missing ledger row", servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_MISSING_LEDGER, callback)
		}
	}

	return expected.Err()
}

func (v *ledgerPolicyVerifier) compareSplitPolicyRow(ctx context.Context, reader dal.PebbleReader, audited dal.OrderedReader, projection policyrecord.Projection, label, name string, record *policyrecord.Record, expected *commonpb.LedgerInfo, callback func(*servicepb.CheckStoreEvent)) error {
	actual := record.Shell()
	if expected != nil {
		v.comparePolicyIdentity(label, name, actual, expected, callback)
		if len(expected.GetAccountTypes()) != 0 || expected.GetMetadataSchema() != nil {
			return fmt.Errorf("invariant: replayed ledger %q shell contains policy fields", name)
		}
	}
	stats := policyFieldComparison{equalTypes: true, equalSchema: true}
	if err := record.VisitFields(ctx, primaryOrderedReader{reader}, projection, name, func(field policyrecord.Field) error {
		return stats.observe(audited, name, field, expected != nil)
	}); err != nil {
		return fmt.Errorf("checking %s ledger %q policy fields: %w", label, name, err)
	}
	if expected == nil {
		v.report(label, name, "unaudited ledger row", servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_UNAUDITED_LEDGER, callback)

		return nil
	}
	if err := stats.checkExpectedCounts(ctx, audited, name); err != nil {
		return err
	}
	if !stats.equalSchema {
		v.report(label, name, "metadata schema", servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_SCHEMA_MISMATCH, callback)
	}
	if !stats.equalTypes {
		v.report(label, name, "account types", servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_ACCOUNT_TYPE_MISMATCH, callback)
	}
	v.comparePolicyMode(label, name, actual, expected, callback)

	return nil
}

type policyFieldComparison struct {
	types, schema           uint64
	equalTypes, equalSchema bool
}

func (s *policyFieldComparison) observe(audited dal.OrderedReader, ledger string, field policyrecord.Field, compare bool) error {
	switch field.Kind {
	case policyrecord.AccountType:
		s.types++
		var actual *commonpb.AccountType
		if field.Present {
			actual = new(commonpb.AccountType)
			if err := actual.UnmarshalVT(field.Value); err != nil {
				return err
			}
		}
		if compare {
			want, err := auditreplay.ReadAccountType(audited, ledger, field.Name)
			if err != nil {
				return err
			}
			s.equalTypes = s.equalTypes && want != nil && proto.Equal(actual, want)
		}
	case policyrecord.AccountField, policyrecord.TransactionField, policyrecord.LedgerField:
		s.schema++
		var actual *commonpb.MetadataFieldSchema
		if field.Present {
			actual = new(commonpb.MetadataFieldSchema)
			if err := actual.UnmarshalVT(field.Value); err != nil {
				return err
			}
		}
		if compare {
			want, err := auditreplay.ReadMetadataField(audited, ledger, metadataTarget(field.Kind), field.Name)
			if err != nil {
				return err
			}
			s.equalSchema = s.equalSchema && want != nil && actual.GetType() == want.GetType()
		}
	case policyrecord.LedgerMetadata:
		// Historically the policy comparison ignores read-time enrichment,
		// but the original enclosing protobuf still required valid wire bytes.
		if field.Present {
			var value commonpb.MetadataValue

			return value.UnmarshalVT(field.Value)
		}
	}

	return nil
}

func metadataTarget(kind policyrecord.FieldKind) commonpb.TargetType {
	switch kind {
	case policyrecord.TransactionField:
		return commonpb.TargetType_TARGET_TYPE_TRANSACTION
	case policyrecord.LedgerField:
		return commonpb.TargetType_TARGET_TYPE_LEDGER
	default:
		return commonpb.TargetType_TARGET_TYPE_ACCOUNT
	}
}

func (s *policyFieldComparison) checkExpectedCounts(ctx context.Context, audited dal.OrderedReader, ledger string) error {
	var types, schema uint64
	if err := auditreplay.VisitAccountTypes(ctx, audited, ledger, func(string, *commonpb.AccountType) { types++ }); err != nil {
		return err
	}
	for _, kind := range []policyrecord.FieldKind{policyrecord.AccountField, policyrecord.TransactionField, policyrecord.LedgerField} {
		if err := auditreplay.VisitMetadataFields(ctx, audited, ledger, metadataTarget(kind), func(string, *commonpb.MetadataFieldSchema) { schema++ }); err != nil {
			return err
		}
	}
	s.equalTypes = s.equalTypes && s.types == types
	s.equalSchema = s.equalSchema && s.schema == schema

	return nil
}

func verifySplitPolicyOwners(ctx context.Context, reader dal.PebbleReader) (retErr error) {
	canonical, err := openPolicyOwners(reader, policyrecord.Canonical)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, canonical.Close()) }()
	global, err := openPolicyOwners(reader, policyrecord.Global)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, global.Close()) }()

	return policyrecord.ScanFieldOwners(ctx, primaryOrderedReader{reader}, func(projection policyrecord.Projection, ledger string) error {
		key, err := policyrecord.OwnerKey(projection, ledger)
		if err != nil {
			return err
		}
		rows := canonical
		if projection == policyrecord.Global {
			rows = global
		}
		if !rows.SeekGE(key) || !bytes.Equal(rows.Key(), key) {
			if err := rows.Error(); err != nil {
				return err
			}

			return fmt.Errorf("orphaned ledger policy fields for projection %d, ledger %q", projection, ledger)
		}

		return nil
	})
}
