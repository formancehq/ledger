package check

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/application/check/auditreplay"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/policyrecord"
)

// ledgerPolicyVerifier compares both ledger projections to the isolated FSM
// replay of verified audit orders. Comparing the copies only to each other
// would miss coordinated corruption. Tombstones retain their final policy.
type ledgerPolicyVerifier struct {
	liveTruncated bool
}

func (v *ledgerPolicyVerifier) compare(ctx context.Context, reader dal.PebbleReader, audited dal.OrderedReader, attrs *attributes.Attributes, callback func(*servicepb.CheckStoreEvent)) (retErr error) {
	if v.liveTruncated {
		return nil
	}
	split, err := query.FragmentedStorageEnabled(reader)
	if err != nil {
		return err
	}
	if split {
		return v.compareSplitPolicies(ctx, reader, audited, attrs, callback)
	}
	if err := policyrecord.ScanFieldOwners(ctx, primaryOrderedReader{reader}, func(policyrecord.Projection, string) error {
		return errors.New("split ledger policy fields are not supported by the published storage layout")
	}); err != nil {
		return err
	}
	// The streaming iterator excludes the empty canonical key.
	empty, err := attrs.Ledger.Get(reader, nil)
	if err != nil {
		return fmt.Errorf("reading empty canonical ledger policy: %w", err)
	}
	if empty != nil {
		if err := v.compareRow(ctx, audited, "canonical", "", empty, nil, callback); err != nil {
			return err
		}
	}
	if err := walkAuditProjection(ctx, reader, audited, attrs.Ledger,
		func(key []byte, stored, expected *commonpb.LedgerInfo) error {
			return v.compareRow(ctx, audited, "canonical", string(key), stored, expected, callback)
		}); err != nil {
		return fmt.Errorf("scanning canonical ledger policies: %w", err)
	}

	iter, err := openPrimaryScan(reader, []byte{dal.ZoneGlobal, dal.SubGlobLedgerInfo}, dal.ZonePrefixUpperBound(dal.ZoneGlobal, dal.SubGlobLedgerInfo))
	if err != nil {
		return fmt.Errorf("reading global ledger policies: %w", err)
	}
	defer func() { retErr = errors.Join(retErr, iter.Close()) }()
	for valid := iter.First(); valid; valid = iter.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := iter.Key()
		name := string(bytes.TrimSuffix(key[2:], []byte{0}))
		if !bytes.Equal(key, globalLedgerPolicyKey(name)) || strings.ContainsRune(name, 0) {
			v.report("global", name, "key encoding", servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_LEDGER_INFO_MISMATCH, callback)

			continue
		}
		value, err := iter.ValueAndErr()
		if err != nil {
			return fmt.Errorf("reading global ledger policy: %w", err)
		}
		info := &commonpb.LedgerInfo{}
		if err := info.UnmarshalVT(value); err != nil {
			return fmt.Errorf("decoding global ledger policy: %w", err)
		}
		expected, err := attrs.Ledger.Get(audited, []byte(name))
		if err != nil {
			return fmt.Errorf("reading audit-derived ledger policy: %w", err)
		}
		if err := v.compareRow(ctx, audited, "global", name, info, expected, callback); err != nil {
			return err
		}
	}
	if err := iter.Error(); err != nil {
		return fmt.Errorf("scanning global ledger policies: %w", err)
	}

	// The canonical replay includes final policies, including tombstones.
	// Use a second scan to detect missing global rows without tracking seen keys.
	expected, err := attrs.Ledger.NewOrderedStreamingIter(audited, nil)
	if err != nil {
		return fmt.Errorf("opening audit-derived ledger policies: %w", err)
	}
	defer func() { retErr = errors.Join(retErr, expected.Close()) }()
	for expected.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := string(expected.Entry().CanonicalKey)
		key := globalLedgerPolicyKey(name)
		// Presence depends only on the physical key. Do not fetch a second
		// full LedgerInfo value during the missing-row pass.
		if !iter.SeekGE(key) || !bytes.Equal(iter.Key(), key) {
			if err := iter.Error(); err != nil {
				return fmt.Errorf("checking global ledger policy presence: %w", err)
			}
			v.report("global", name, "missing ledger row", servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_MISSING_LEDGER, callback)
		}
	}

	return expected.Err()
}

func globalLedgerPolicyKey(name string) []byte {
	return dal.NewKeyBuilder().PutZonePrefix(dal.ZoneGlobal, dal.SubGlobLedgerInfo).PutLedgerName(name).Build()
}

func (v *ledgerPolicyVerifier) compareRow(ctx context.Context, audited dal.OrderedReader, projection, name string, info, expected *commonpb.LedgerInfo, callback func(*servicepb.CheckStoreEvent)) error {
	if expected == nil {
		v.report(projection, name, "unaudited ledger row", servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_UNAUDITED_LEDGER, callback)

		return nil
	}
	if info == nil {
		v.report(projection, name, "missing ledger row", servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_MISSING_LEDGER, callback)

		return nil
	}

	v.comparePolicyIdentity(projection, name, info, expected, callback)
	if expected.GetMetadataSchema() != nil {
		return fmt.Errorf("invariant: replayed ledger %q shell contains a metadata schema", name)
	}
	schemaMatches, err := compareAuditedLedgerSchema(ctx, audited, name, info.GetMetadataSchema())
	if err != nil {
		return fmt.Errorf("comparing audited metadata schema for ledger %q: %w", name, err)
	}
	if !schemaMatches {
		v.report(projection, name, "metadata schema", servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_SCHEMA_MISMATCH, callback)
	}
	if len(expected.GetAccountTypes()) != 0 {
		return fmt.Errorf("invariant: replayed ledger %q shell contains account types", name)
	}
	storedTypes := info.GetAccountTypes()
	count, equal := 0, true
	if err := auditreplay.VisitAccountTypes(ctx, audited, name, func(rule string, expected *commonpb.AccountType) {
		count++
		stored, present := storedTypes[rule]
		equal = equal && present && proto.Equal(stored, expected)
	}); err != nil {
		return fmt.Errorf("comparing audited account types for ledger %q: %w", name, err)
	}
	if !equal || count != len(storedTypes) {
		v.report(projection, name, "account types", servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_ACCOUNT_TYPE_MISMATCH, callback)
	}
	v.comparePolicyMode(projection, name, info, expected, callback)

	return nil
}

func (v *ledgerPolicyVerifier) comparePolicyIdentity(projection, name string, info, expected *commonpb.LedgerInfo, callback func(*servicepb.CheckStoreEvent)) {
	if info.GetName() != name {
		v.report(projection, name, "name", servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_LEDGER_INFO_MISMATCH, callback)
	}
	if !expected.GetDeletedAt().EqualVT(info.GetDeletedAt()) {
		v.report(projection, name, "deletion state", servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_LEDGER_INFO_MISMATCH, callback)
	}
}

func (v *ledgerPolicyVerifier) comparePolicyMode(projection, name string, info, expected *commonpb.LedgerInfo, callback func(*servicepb.CheckStoreEvent)) {
	if expected.GetDefaultEnforcementMode() != info.GetDefaultEnforcementMode() {
		v.report(projection, name, "default enforcement mode", servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_DEFAULT_ENFORCEMENT_MODE_MISMATCH, callback)
	}
	if expected.GetMode() != info.GetMode() {
		v.report(projection, name, "mode", servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_LEDGER_INFO_MISMATCH, callback)
	}
	if !expected.GetMirrorSource().EqualVT(info.GetMirrorSource()) {
		v.report(projection, name, "mirror source", servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_LEDGER_INFO_MISMATCH, callback)
	}
}

func compareAuditedLedgerSchema(ctx context.Context, audited dal.OrderedReader, name string, schema *commonpb.MetadataSchema) (bool, error) {
	equal := true
	for _, projection := range []struct {
		target commonpb.TargetType
		fields map[string]*commonpb.MetadataFieldSchema
	}{
		{commonpb.TargetType_TARGET_TYPE_ACCOUNT, schema.GetAccountFields()},
		{commonpb.TargetType_TARGET_TYPE_TRANSACTION, schema.GetTransactionFields()},
		{commonpb.TargetType_TARGET_TYPE_LEDGER, schema.GetLedgerFields()},
	} {
		count := 0
		if err := auditreplay.VisitMetadataFields(ctx, audited, name, projection.target, func(key string, expected *commonpb.MetadataFieldSchema) {
			count++
			actual, present := projection.fields[key]
			equal = equal && present && expected.GetType() == actual.GetType()
		}); err != nil {
			return false, err
		}
		equal = equal && count == len(projection.fields)
	}

	return equal, nil
}

func (v *ledgerPolicyVerifier) report(projection, name, field string, kind servicepb.CheckStoreErrorType, callback func(*servicepb.CheckStoreEvent)) {
	// Mirror sources can carry credentials; never include configuration values.
	callback(errorEvent(kind, fmt.Sprintf("%s ledger %q %s differs from audit-derived state", projection, name, field), 0, name, "", ""))
}
