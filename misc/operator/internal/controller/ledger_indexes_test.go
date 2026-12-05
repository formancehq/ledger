package controller

import (
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

// canonicalList returns the sorted canonical keys of the managed set.
func canonicalList(indexes []managedIndex) []string {
	if len(indexes) == 0 {
		return nil
	}

	out := make([]string, 0, len(indexes))
	for _, mi := range indexes {
		out = append(out, mi.canonical)
	}

	sort.Strings(out)

	return out
}

// ---------------------------------------------------------------------------
// desiredIndexes — flattening + CRD→CLI mapping
// ---------------------------------------------------------------------------

func TestDesiredIndexes_Nil(t *testing.T) {
	t.Parallel()

	assert.Nil(t, desiredIndexes(nil))
}

func TestDesiredIndexes_Empty(t *testing.T) {
	t.Parallel()

	// A present-but-empty spec is "managed with zero indexes" — non-nil input,
	// empty result.
	assert.Empty(t, desiredIndexes(&ledgerv1alpha1.LedgerIndexesSpec{}))
}

func TestDesiredIndexes_AllKinds(t *testing.T) {
	t.Parallel()

	got := desiredIndexes(&ledgerv1alpha1.LedgerIndexesSpec{
		Transaction: []string{"reference", "sourceAddress", "destinationAddress", "insertedAt", "revertedAt"},
		Account:     []string{"asset"},
		Metadata: []ledgerv1alpha1.MetadataIndexSpec{
			{Target: "account", Key: "category", Type: "string"},
			{Target: "transaction", Key: "priority", Type: "int64"},
		},
	})

	assert.ElementsMatch(t, []string{
		"reference", "source-address", "destination-address", "inserted-at", "reverted-at",
		"account-asset",
		"metadata:account:category", "metadata:transaction:priority",
	}, canonicalList(got))

	// The CLI invocation fields must be correct for a metadata index.
	var meta managedIndex
	for _, mi := range got {
		if mi.canonical == "metadata:account:category" {
			meta = mi
		}
	}
	require.Equal(t, metadataTypeFlag, meta.typeFlag)
	assert.Equal(t, "account", meta.target)
	assert.Equal(t, "category", meta.key)
	assert.Equal(t, "string", meta.mdType)
}

func TestDesiredIndexes_SkipsUnknownAndDuplicates(t *testing.T) {
	t.Parallel()

	got := desiredIndexes(&ledgerv1alpha1.LedgerIndexesSpec{
		Transaction: []string{"reference", "reference", "bogus"},
		Account:     []string{"asset", "unknown"},
		Metadata: []ledgerv1alpha1.MetadataIndexSpec{
			{Target: "ledger", Key: "k", Type: "string"}, // ledger target unrepresentable
			{Target: "account", Key: "", Type: "string"}, // empty key
			{Target: "account", Key: "k", Type: "bogus"}, // bad type
		},
	})

	assert.ElementsMatch(t, []string{"reference", "account-asset"}, canonicalList(got))
}

// ---------------------------------------------------------------------------
// createArgs / dropArgs / setMetadataTypeArgs
// ---------------------------------------------------------------------------

func TestManagedIndex_Args_Builtin(t *testing.T) {
	t.Parallel()

	mi := managedIndex{canonical: "reference", typeFlag: "reference"}
	assert.Equal(t, []string{"indexes", "create", "--ledger", "L", "--type", "reference"}, mi.createArgs("L"))
	assert.Equal(t, []string{"indexes", "drop", "--ledger", "L", "--type", "reference"}, mi.dropArgs("L"))
}

func TestManagedIndex_Args_Metadata(t *testing.T) {
	t.Parallel()

	mi := managedIndex{
		canonical: "metadata:account:category",
		typeFlag:  metadataTypeFlag,
		target:    "account",
		key:       "category",
		mdType:    "string",
	}
	assert.Equal(t, []string{"indexes", "create", "--ledger", "L", "--type", "metadata", "--target", "account", "--key", "category"}, mi.createArgs("L"))
	assert.Equal(t, []string{"indexes", "drop", "--ledger", "L", "--type", "metadata", "--target", "account", "--key", "category"}, mi.dropArgs("L"))
	assert.Equal(t, []string{"ledgers", "set-metadata-type", "--ledger", "L", "--target", "account", "--key", "category", "--type", "string"}, mi.setMetadataTypeArgs("L"))
}

// ---------------------------------------------------------------------------
// canonical round-trip
// ---------------------------------------------------------------------------

func TestCanonicalRoundTrip(t *testing.T) {
	t.Parallel()

	cases := []struct{ typeFlag, target, key string }{
		{"reference", "", ""},
		{"account-asset", "", ""},
		{"metadata", "account", "category"},
		{"metadata", "transaction", "weird:key:with:colons"},
	}

	for _, c := range cases {
		canonical := canonicalIndex(c.typeFlag, c.target, c.key)
		gotType, gotTarget, gotKey := parseCanonicalIndex(canonical)
		assert.Equal(t, c.typeFlag, gotType, canonical)
		assert.Equal(t, c.target, gotTarget, canonical)
		assert.Equal(t, c.key, gotKey, canonical)
	}
}

// ---------------------------------------------------------------------------
// parseActualIndexes — protojson shape of `indexes list --json`
// ---------------------------------------------------------------------------

func TestParseActualIndexes_Empty(t *testing.T) {
	t.Parallel()

	for _, in := range []string{"", "  ", "[]", "[]\n"} {
		got, err := parseActualIndexes(in)
		require.NoError(t, err, in)
		assert.Empty(t, got, in)
	}
}

func TestParseActualIndexes_AllKinds(t *testing.T) {
	t.Parallel()

	// Shape mirrors protojson of []*commonpb.Index: oneof member inlined under
	// its camelCase name, enums as string names, EmitUnpopulated fills scalars.
	const out = `[
	  {"id": {"txBuiltin": "TX_BUILTIN_INDEX_REFERENCE"}, "ledger": "L", "forwardEncodingVersion": 1},
	  {"id": {"txBuiltin": "TX_BUILTIN_INDEX_SOURCE_ADDRESS"}, "ledger": "L"},
	  {"id": {"accountBuiltin": "ACCT_BUILTIN_INDEX_ASSET"}, "ledger": "L"},
	  {"id": {"metadata": {"target": "TARGET_TYPE_ACCOUNT", "key": "category"}}, "ledger": "L"},
	  {"id": {"metadata": {"target": "TARGET_TYPE_TRANSACTION", "key": "priority"}}, "ledger": "L"}
	]`

	got, err := parseActualIndexes(out)
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{
		"reference":                     true,
		"source-address":                true,
		"account-asset":                 true,
		"metadata:account:category":     true,
		"metadata:transaction:priority": true,
	}, got)
}

func TestParseActualIndexes_SkipsUnrepresentable(t *testing.T) {
	t.Parallel()

	// The ID tx-builtin, log builtins, ledger-target metadata, and unknown
	// account builtins are all CRD-unrepresentable: they must never appear as
	// candidates (so they are never dropped).
	const out = `[
	  {"id": {"txBuiltin": "TX_BUILTIN_INDEX_ID"}, "ledger": "L"},
	  {"id": {"logBuiltin": "LOG_BUILTIN_INDEX_DATE"}, "ledger": "L"},
	  {"id": {"metadata": {"target": "TARGET_TYPE_LEDGER", "key": "env"}}, "ledger": "L"},
	  {"id": {"accountBuiltin": "ACCT_BUILTIN_INDEX_UNSPECIFIED"}, "ledger": "L"},
	  {"id": {"txBuiltin": "TX_BUILTIN_INDEX_REFERENCE"}, "ledger": "L"}
	]`

	got, err := parseActualIndexes(out)
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"reference": true}, got)
}

func TestParseActualIndexes_BadJSON(t *testing.T) {
	t.Parallel()

	_, err := parseActualIndexes("not json")
	require.Error(t, err)
}

// ---------------------------------------------------------------------------
// parseSchema + metadataFieldNeedsUpdate
// ---------------------------------------------------------------------------

func TestMetadataFieldNeedsUpdate(t *testing.T) {
	t.Parallel()

	const out = `{
	  "accountFields": {"category": {"declaredType": "METADATA_TYPE_STRING"}},
	  "transactionFields": {"priority": {"declaredType": "METADATA_TYPE_INT64"}}
	}`

	schema, err := parseSchema(out)
	require.NoError(t, err)

	// Absent field → needs declaring.
	assert.True(t, metadataFieldNeedsUpdate(schema, managedIndex{target: "account", key: "missing", mdType: "string"}))
	// Present, matching type → no update.
	assert.False(t, metadataFieldNeedsUpdate(schema, managedIndex{target: "account", key: "category", mdType: "string"}))
	// Present, different type → needs re-declaring (type change is reconciled,
	// not silently ignored).
	assert.True(t, metadataFieldNeedsUpdate(schema, managedIndex{target: "account", key: "category", mdType: "int64"}))
	assert.False(t, metadataFieldNeedsUpdate(schema, managedIndex{target: "transaction", key: "priority", mdType: "int64"}))
}

func TestParseSchema_Empty(t *testing.T) {
	t.Parallel()

	schema, err := parseSchema("")
	require.NoError(t, err)
	_, ok := schema.declaredType("account", "x")
	assert.False(t, ok)
}

// ---------------------------------------------------------------------------
// diffIndexes — complete supported set when managed
// ---------------------------------------------------------------------------

func canonicalsOf(indexes []managedIndex) []string {
	out := make([]string, 0, len(indexes))
	for _, mi := range indexes {
		out = append(out, mi.canonical)
	}

	return out
}

func TestDiffIndexesManagedSet(t *testing.T) {
	t.Parallel()
	desired := desiredIndexes(&ledgerv1alpha1.LedgerIndexesSpec{Transaction: []string{"reference"}})
	diff := diffIndexes(desired, map[string]bool{"reference": true, "address": true, "metadata:account:old": true})
	assert.Empty(t, diff.toCreate)
	assert.Equal(t, []string{"address", "metadata:account:old"}, canonicalsOf(diff.toDrop))
	assert.Equal(t, "account", diff.toDrop[1].target)
	assert.Equal(t, "old", diff.toDrop[1].key)

	empty := diffIndexes(nil, map[string]bool{"reference": true})
	assert.Equal(t, []string{"reference"}, canonicalsOf(empty.toDrop))
}

func TestNextAppliedIndexesTracksPartialProgress(t *testing.T) {
	t.Parallel()
	got := nextAppliedIndexes([]string{"reference", "address"}, indexDiff{
		toCreate: []managedIndex{{canonical: "timestamp"}},
		toDrop:   []managedIndex{{canonical: "address"}},
	})
	assert.Equal(t, []string{"reference", "timestamp"}, got)
}

func TestDiffIndexes_MixedWithMetadataDrop(t *testing.T) {
	t.Parallel()

	desired := desiredIndexes(&ledgerv1alpha1.LedgerIndexesSpec{
		Transaction: []string{"reference"},
		Metadata:    []ledgerv1alpha1.MetadataIndexSpec{{Target: "account", Key: "category", Type: "string"}},
	})
	actual := map[string]bool{"timestamp": true, "metadata:account:old": true}

	diff := diffIndexes(desired, actual)

	assert.ElementsMatch(t, []string{"reference", "metadata:account:category"}, canonicalsOf(diff.toCreate))
	assert.ElementsMatch(t, []string{"timestamp", "metadata:account:old"}, canonicalsOf(diff.toDrop))

	// The metadata drop must carry reconstructed target/key for the CLI call.
	for _, mi := range diff.toDrop {
		if mi.canonical == "metadata:account:old" {
			assert.Equal(t, metadataTypeFlag, mi.typeFlag)
			assert.Equal(t, "account", mi.target)
			assert.Equal(t, "old", mi.key)
		}
	}
}
