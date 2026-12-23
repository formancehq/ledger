package state

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zeebo/blake3"

	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
)

// Historical caller scopes are audit data, not permissions to re-evaluate.
// A scope rename must not rewrite their hashed pre-image during verification.
func TestCallerSnapshotPayloadPreservesRC1ScopeNames(t *testing.T) {
	t.Parallel()

	snapshot := &commonpb.CallerSnapshot{Principal: &commonpb.CallerSnapshot_Anonymous{
		Anonymous: &commonpb.AnonymousCaller{Scopes: []string{"ledger:TransactionRead"}},
	}}
	oldPayload := buildCallerSnapshotPayload(snapshot)
	require.Equal(t, goldenBuildSnapshot(snapshot), oldPayload)
	require.True(t, bytes.Contains(oldPayload, []byte("ledger:TransactionRead")))
	require.False(t, bytes.Contains(oldPayload, []byte("ledger:ReadTransaction")))
}

func TestSignaturePayloadBindsAlgorithmForEverySignedEntry(t *testing.T) {
	t.Parallel()
	ed25519 := &signaturepb.SignedApplyBatch{
		KeyId: "key", Signature: []byte("signature"), Payload: []byte("batch"),
	}
	ed25519Bytes := goldenBuildSignature(ed25519)
	require.Equal(t, ed25519Bytes, buildSignaturePayload(ed25519))

	future := &signaturepb.SignedApplyBatch{
		KeyId: ed25519.GetKeyId(), Signature: ed25519.GetSignature(), Payload: ed25519.GetPayload(),
		Algorithm: signaturepb.Algorithm(1),
	}
	require.Equal(t, goldenBuildSignature(future), buildSignaturePayload(future))
	require.NotEqual(t, ed25519Bytes, buildSignaturePayload(future))

	entry := &auditpb.AuditEntry{Sequence: 1, Outcome: &auditpb.AuditEntry_Success{Success: &auditpb.AuditSuccess{}}, Signature: future}
	futureHeader, err := BuildHashedHeaderPayload(entry)
	require.NoError(t, err)
	entry.Signature = ed25519
	ed25519Header, err := BuildHashedHeaderPayload(entry)
	require.NoError(t, err)
	require.NotEqual(t, ed25519Header, futureHeader)
}

// TestHashChain_Envelope_Golden pins the WHOLE chain spec — both the
// envelope encoding rules (header + per-item) AND the keyed BLAKE3
// formula — by reproducing the hash by hand for a realistic
// AuditEntry+AuditItem fixture. Any drift in:
//   - the field-ordering inside HashedHeaderPayload / PerItemPayload
//   - the length-prefix convention (u32 BE)
//   - the sort order on maps / repeated string slices
//   - the keyed-BLAKE3 derivation from ClusterID
//   - the concatenation order H(header || items... || lastHash)
//
// will trip this test even if every individual piece still looks
// self-consistent. It is the single anchor an external (cross-language)
// verifier compares its implementation against.
//
// If you intentionally bump the envelope spec, change the version of
// the algorithm enum and add a parallel "v2" generator and golden — do
// not edit this fixture, otherwise historical entries become
// unverifiable.
func TestHashChain_Envelope_Golden(t *testing.T) {
	t.Parallel()

	const clusterID = "golden-cluster-id"

	// Realistic SUCCESS entry: two ledgers in the proposal (unsorted to
	// exercise the builder's sort), a caller snapshot with two scopes
	// (also unsorted) + key_id source. The failure variant — which is
	// the only path that still carries a Go map in the hashed pre-image
	// (AuditFailure.context) — is covered by TestHashChain_Envelope_Failure
	// below; we keep both around so any drift between the production
	// builder and the golden spec is caught regardless of outcome.
	entry := &auditpb.AuditEntry{
		Sequence:    42,
		Timestamp:   &commonpb.Timestamp{Data: 1700000000},
		ProposalId:  77,
		OrderCount:  2,
		HashVersion: uint32(commonpb.HashAlgorithm_HASH_ALGORITHM_BLAKE3),
		Ledgers:     []string{"ledger-b", "ledger-a"}, // intentionally un-sorted: builder must sort
		Outcome: &auditpb.AuditEntry_Success{
			Success: &auditpb.AuditSuccess{
				MinLogSequence: 100,
				MaxLogSequence: 101,
			},
		},
		CallerSnapshot: &commonpb.CallerSnapshot{
			Principal: &commonpb.CallerSnapshot_Authenticated{
				Authenticated: &commonpb.AuthenticatedCaller{
					Identity: &commonpb.CallerIdentity{
						Subject: "alice",
						Source:  &commonpb.CallerIdentity_KeyId{KeyId: "kid-1"},
					},
					Scopes:    []string{"write", "read"}, // builder must sort
					Superuser: false,
				},
			},
		},
		Idempotency: &commonpb.Idempotency{Key: "batch-key-42", ExpiresAt: 0x0102030405060708},
		Signature: &signaturepb.SignedApplyBatch{
			KeyId:     "sign-kid",
			Signature: []byte("sig-bytes"),
			Payload:   []byte("batch-payload"),
		},
	}

	items := []*auditpb.AuditItem{
		{OrderIndex: 0, LogSequence: 100, SerializedOrder: []byte("order-A")},
		{OrderIndex: 1, LogSequence: 0, SerializedOrder: []byte("order-B")}, // log_sequence=0 simulates idempotent reference
	}

	lastHash := []byte("previous-chain-link")

	// 1. Build via the production helpers.
	headerPayload, err := BuildHashedHeaderPayload(entry)
	require.NoError(t, err)

	hashSlices := make([][]byte, 0, 1+len(items))
	hashSlices = append(hashSlices, headerPayload)

	for _, item := range items {
		hashSlices = append(hashSlices, BuildPerItemPayload(item))
	}

	g := processing.NewHashGenerator(commonpb.HashAlgorithm_HASH_ALGORITHM_BLAKE3, clusterID)
	_, gotHash := g.Compute(nil, lastHash, hashSlices)

	// 2. Recompute the same hash entirely by hand (no production helpers
	//    in the pre-image construction, no HashGenerator). The aim is to
	//    pin the spec, not to test that the helpers are self-consistent.
	expectedHeader := goldenBuildHeader(entry)
	require.Equal(t, expectedHeader, headerPayload,
		"BuildHashedHeaderPayload drifted from the golden hand-rolled spec")

	expectedItem0 := goldenBuildPerItem(items[0])
	require.Equal(t, expectedItem0, BuildPerItemPayload(items[0]),
		"BuildPerItemPayload drifted from the golden hand-rolled spec (item 0)")

	expectedItem1 := goldenBuildPerItem(items[1])
	require.Equal(t, expectedItem1, BuildPerItemPayload(items[1]),
		"BuildPerItemPayload drifted from the golden hand-rolled spec (item 1)")

	keyMaterial := blake3.Sum256([]byte("audit-hash:blake3:v1:" + clusterID))

	hasher, err := blake3.NewKeyed(keyMaterial[:])
	require.NoError(t, err)
	_, _ = hasher.Write(expectedHeader)
	_, _ = hasher.Write(expectedItem0)
	_, _ = hasher.Write(expectedItem1)
	_, _ = hasher.Write(lastHash)
	expectedHash := hasher.Sum(nil)

	require.Equal(t, expectedHash, gotHash,
		"audit chain hash drifted from H(blake3-key(clusterID), header || items... || lastHash). "+
			"If this drift is intentional, bump commonpb.HashAlgorithm and add a new envelope version.")
}

// TestHashChain_Envelope_SystemCaller pins the system principal tag in the hash
// pre-image and proves a system-attributed entry differs from a caller-less one.
func TestHashChain_Envelope_SystemCaller(t *testing.T) {
	t.Parallel()

	base := func() *auditpb.AuditEntry {
		return &auditpb.AuditEntry{
			Sequence:    7,
			Timestamp:   &commonpb.Timestamp{Data: 1700000000},
			ProposalId:  9,
			OrderCount:  1,
			HashVersion: uint32(commonpb.HashAlgorithm_HASH_ALGORITHM_BLAKE3),
			Ledgers:     []string{"ledger-a"},
			Outcome: &auditpb.AuditEntry_Success{
				Success: &auditpb.AuditSuccess{MinLogSequence: 1, MaxLogSequence: 1},
			},
		}
	}

	systemEntry := base()
	systemEntry.CallerSnapshot = commands.SystemCallerSnapshot(commands.ComponentQueryCheckpoint)

	systemHeader, err := BuildHashedHeaderPayload(systemEntry)
	require.NoError(t, err)

	// Production builder agrees with the hand-rolled spec for the new tag.
	require.Equal(t, goldenBuildHeader(systemEntry), systemHeader,
		"buildCallerSnapshotPayload drifted from the golden spec for system principal")

	// System-attributed vs caller-less must produce different pre-images.
	nilCallerHeader, err := BuildHashedHeaderPayload(base())
	require.NoError(t, err)
	require.NotEqual(t, nilCallerHeader, systemHeader,
		"a system-tagged audit entry must not hash identically to a caller-less one")
}

func TestCallerSnapshotPayload_PrincipalVariantsGoldenAndDistinct(t *testing.T) {
	t.Parallel()

	snapshots := map[string]*commonpb.CallerSnapshot{
		"oidc": {Principal: &commonpb.CallerSnapshot_Authenticated{Authenticated: &commonpb.AuthenticatedCaller{
			Identity: &commonpb.CallerIdentity{Subject: "alice", Source: &commonpb.CallerIdentity_Issuer{Issuer: "https://idp.example.com"}},
			Scopes:   []string{"write", "read"},
		}}},
		"ed25519": {Principal: &commonpb.CallerSnapshot_Authenticated{Authenticated: &commonpb.AuthenticatedCaller{
			Identity:  &commonpb.CallerIdentity{Subject: "service", Source: &commonpb.CallerIdentity_KeyId{KeyId: "key-7"}},
			Superuser: true,
		}}},
		"anonymous": {Principal: &commonpb.CallerSnapshot_Anonymous{Anonymous: &commonpb.AnonymousCaller{
			Scopes: []string{"ledger:read"},
		}}},
		"system":        commands.SystemCallerSnapshot(commands.ComponentMirror),
		"auth-disabled": {Principal: &commonpb.CallerSnapshot_AuthDisabled{AuthDisabled: &commonpb.AuthDisabledCaller{}}},
	}

	encoded := make(map[string]string, len(snapshots))
	for name, snapshot := range snapshots {
		got := buildCallerSnapshotPayload(snapshot)
		require.Equal(t, goldenBuildSnapshot(snapshot), got, "%s principal", name)
		encoded[name] = string(got)
	}

	for left, leftBytes := range encoded {
		for right, rightBytes := range encoded {
			if left < right {
				require.NotEqual(t, leftBytes, rightBytes, "%s and %s must hash differently", left, right)
			}
		}
	}
}

// TestHashChain_Envelope_Failure exercises the failure outcome path. The
// AuditFailure.context map<string,string> is the only Go map left in the
// hashed pre-image after PR #542, so a desync between buildAuditFailurePayload
// and goldenBuildFailure on key ordering would silently produce drifting
// hashes — the success-only golden case above misses that drift entirely.
// We deliberately seed the map with keys that hash-iterate in a different
// order than they sort, forcing both builders to actually run the sort.
func TestHashChain_Envelope_Failure(t *testing.T) {
	t.Parallel()

	const clusterID = "golden-cluster-id"

	entry := &auditpb.AuditEntry{
		Sequence:    43,
		Timestamp:   &commonpb.Timestamp{Data: 1700000001},
		ProposalId:  78,
		OrderCount:  3,
		HashVersion: uint32(commonpb.HashAlgorithm_HASH_ALGORITHM_BLAKE3),
		Ledgers:     []string{"ledger-a"},
		Outcome: &auditpb.AuditEntry_Failure{
			Failure: &auditpb.AuditFailure{

				// Intentionally unsorted: the builder must sort the field keys.
				Details: commonpb.MustFailureDetails("INSUFFICIENT_FUNDS", map[string]string{
					"balance": "9",
					"account": "bank",
					"amount":  "10",
					"asset":   "USD",
					"color":   "",
				}),
			},
		},
	}

	items := []*auditpb.AuditItem{
		{OrderIndex: 0, LogSequence: 0, SerializedOrder: []byte("order-A")},
		{OrderIndex: 1, LogSequence: 0, SerializedOrder: []byte("order-B")},
		{OrderIndex: 2, LogSequence: 0, SerializedOrder: []byte("order-C")},
	}

	lastHash := []byte("previous-chain-link")

	headerPayload, err := BuildHashedHeaderPayload(entry)
	require.NoError(t, err)

	expectedHeader := goldenBuildHeader(entry)
	require.Equal(t, expectedHeader, headerPayload,
		"BuildHashedHeaderPayload drifted from golden spec on the failure path "+
			"(likely a regression on AuditFailure.context map sort order)")

	hashSlices := make([][]byte, 0, 1+len(items))
	hashSlices = append(hashSlices, headerPayload)
	for _, item := range items {
		hashSlices = append(hashSlices, BuildPerItemPayload(item))
	}

	g := processing.NewHashGenerator(commonpb.HashAlgorithm_HASH_ALGORITHM_BLAKE3, clusterID)
	_, gotHash := g.Compute(nil, lastHash, hashSlices)

	keyMaterial := blake3.Sum256([]byte("audit-hash:blake3:v1:" + clusterID))
	hasher, err := blake3.NewKeyed(keyMaterial[:])
	require.NoError(t, err)
	_, _ = hasher.Write(expectedHeader)
	for _, item := range items {
		_, _ = hasher.Write(goldenBuildPerItem(item))
	}
	_, _ = hasher.Write(lastHash)
	expectedHash := hasher.Sum(nil)

	require.Equal(t, expectedHash, gotHash,
		"audit chain hash for a failure entry drifted from golden spec")

	// Stability under repeated builds — protects against a future
	// "optimization" that re-introduces map iteration order into the
	// canonical payload.
	for i := range 5 {
		again, err := BuildHashedHeaderPayload(entry)
		require.NoError(t, err)
		require.Equal(t, headerPayload, again,
			"BuildHashedHeaderPayload is not stable across calls (iteration %d)", i)
	}
}

// A cluster-policy entry binds its outcome tag and the exact stored policy
// bytes; changing either changes the header.
func TestHashChain_Envelope_ClusterPolicy(t *testing.T) {
	t.Parallel()

	policy := []byte("serialized-policy")
	entry := &auditpb.AuditEntry{
		Sequence:       44,
		Timestamp:      &commonpb.Timestamp{Data: 1700000002},
		ProposalId:     79,
		HashVersion:    uint32(commonpb.HashAlgorithm_HASH_ALGORITHM_BLAKE3),
		CallerSnapshot: commands.SystemCallerSnapshot(commands.ComponentClusterPolicy),
		Outcome: &auditpb.AuditEntry_ClusterPolicy{
			ClusterPolicy: &auditpb.AuditClusterPolicy{SerializedPolicy: policy},
		},
	}

	header, err := BuildHashedHeaderPayload(entry)
	require.NoError(t, err)
	require.Equal(t, goldenBuildHeader(entry), header)

	tampered := entry.CloneVT()
	tampered.GetClusterPolicy().SerializedPolicy = []byte("serialized-policz")
	tamperedHeader, err := BuildHashedHeaderPayload(tampered)
	require.NoError(t, err)
	require.NotEqual(t, header, tamperedHeader)

	asSuccess := entry.CloneVT()
	asSuccess.Outcome = &auditpb.AuditEntry_Success{Success: &auditpb.AuditSuccess{}}
	successHeader, err := BuildHashedHeaderPayload(asSuccess)
	require.NoError(t, err)
	require.NotEqual(t, header, successHeader)
}

// TestAuditEntry_MarshalDeterministicVT_StableAcrossRuns guards the OTHER
// canonicalisation path: appendAuditEntries persists AuditEntry via
// MarshalDeterministicVT, so cross-node byte compares on the audit stream
// depend on this method being a pure function of the entry's contents.
// vtproto's generated code sorts map keys, but the test pins that contract
// explicitly — a future regeneration that flips back to map-iteration
// order would break the persisted-byte invariant without warning today.
func TestAuditEntry_MarshalDeterministicVT_StableAcrossRuns(t *testing.T) {
	t.Parallel()

	entry := &auditpb.AuditEntry{
		Sequence:    99,
		Timestamp:   &commonpb.Timestamp{Data: 1700000002},
		ProposalId:  100,
		OrderCount:  1,
		HashVersion: uint32(commonpb.HashAlgorithm_HASH_ALGORITHM_BLAKE3),
		Ledgers:     []string{"ledger-a"},
		Outcome: &auditpb.AuditEntry_Failure{
			Failure: &auditpb.AuditFailure{

				Details: commonpb.MustFailureDetails("ACCOUNT_METADATA_KEY_LIMIT_EXCEEDED", map[string]string{
					"dimension": "value",
					"limit":     "16",
					"actual":    "17",
					"key":       "k1",
					"account":   "bank",
				}),
			},
		},
	}

	baseline := entry.MarshalDeterministicVT(nil)
	require.NotEmpty(t, baseline)

	for i := range 10 {
		got := entry.MarshalDeterministicVT(nil)
		require.Equal(t, baseline, got,
			"MarshalDeterministicVT is not stable across calls (iteration %d) — "+
				"a regression here breaks cross-node byte compares on the audit stream",
			i)
	}
}

// goldenBuildHeader implements the envelope spec from scratch, without
// using anything from audit_envelope.go. Any change to the production
// builder that diverges from this spec must also update this function —
// the diff between the two is the contract.
func goldenBuildHeader(e *auditpb.AuditEntry) []byte {
	var buf []byte

	buf = goldenU64(buf, e.GetSequence())
	buf = goldenU64(buf, e.GetTimestamp().GetData())
	buf = goldenU64(buf, e.GetProposalId())
	buf = goldenU32(buf, e.GetOrderCount())
	buf = goldenU32(buf, e.GetHashVersion())

	ledgers := append([]string(nil), e.GetLedgers()...)
	goldenSortStrings(ledgers)
	buf = goldenU32(buf, uint32(len(ledgers)))

	for _, l := range ledgers {
		buf = goldenLenString(buf, l)
	}

	switch out := e.GetOutcome().(type) {
	case *auditpb.AuditEntry_Success:
		buf = append(buf, 0x00) // outcome_tag = success
		success := goldenBuildSuccess(out.Success)
		if len(e.GetEffectsHash()) != 0 {
			success = goldenLenBytes(success, e.GetEffectsHash())
		}
		buf = goldenLenBytes(buf, success)
	case *auditpb.AuditEntry_Failure:
		buf = append(buf, 0x01) // outcome_tag = failure
		buf = goldenLenBytes(buf, goldenBuildFailure(out.Failure))
	case *auditpb.AuditEntry_ClusterPolicy:
		buf = append(buf, 0x02) // outcome_tag = cluster_policy
		buf = goldenLenBytes(buf, out.ClusterPolicy.GetSerializedPolicy())
	default:
		buf = append(buf, 0x00)
		buf = goldenLenBytes(buf, nil)
	}

	if snap := e.GetCallerSnapshot(); snap != nil {
		buf = goldenLenBytes(buf, goldenBuildSnapshot(snap))
	} else {
		buf = goldenLenBytes(buf, nil)
	}

	buf = goldenLenString(buf, e.GetIdempotency().GetKey())
	buf = goldenU64(buf, e.GetIdempotency().GetExpiresAt())
	buf = goldenLenBytes(buf, goldenBuildSignature(e.GetSignature()))
	if ids := e.GetRequiredCapabilities(); len(ids) != 0 {
		buf = goldenU32(buf, uint32(len(ids)))
		for _, id := range ids {
			buf = goldenU32(buf, id)
		}
	}

	return buf
}

func TestAuditCapabilitiesLegacyAndTamper(t *testing.T) {
	t.Parallel()
	entry := &auditpb.AuditEntry{Sequence: 1, Outcome: &auditpb.AuditEntry_Success{Success: &auditpb.AuditSuccess{}}}
	legacy, err := BuildHashedHeaderPayload(entry)
	require.NoError(t, err)
	require.Equal(t, goldenBuildHeader(entry), legacy)

	entry.RequiredCapabilities = []uint32{7, 11}
	bound, err := BuildHashedHeaderPayload(entry)
	require.NoError(t, err)
	require.Equal(t, goldenBuildHeader(entry), bound)
	require.NotEqual(t, legacy, bound)

	entry.RequiredCapabilities[1] = 12
	tampered, err := BuildHashedHeaderPayload(entry)
	require.NoError(t, err)
	require.NotEqual(t, bound, tampered)
	entry.RequiredCapabilities = nil
	stripped, err := BuildHashedHeaderPayload(entry)
	require.NoError(t, err)
	require.Equal(t, legacy, stripped)
}

func goldenBuildSignature(sb *signaturepb.SignedApplyBatch) []byte {
	if sb == nil {
		return nil
	}

	var buf []byte
	buf = goldenLenString(buf, sb.GetKeyId())
	buf = goldenLenBytes(buf, sb.GetSignature())
	buf = goldenLenBytes(buf, sb.GetPayload())
	buf = goldenU32(buf, uint32(sb.GetAlgorithm()))

	return buf
}

func goldenBuildSuccess(s *auditpb.AuditSuccess) []byte {
	var buf []byte
	buf = goldenU64(buf, s.GetMinLogSequence())
	buf = goldenU64(buf, s.GetMaxLogSequence())

	for _, count := range s.GetNewVolumeCounts() {
		buf = goldenLenString(buf, count.GetLedger())
		buf = goldenU64(buf, count.GetCount())
	}

	return buf
}

func goldenBuildFailure(f *auditpb.AuditFailure) []byte {
	var buf []byte
	buf = goldenU32(buf, uint32(f.GetReason()))
	var armNumber uint32
	if details := f.GetDetails(); details != nil {
		message := details.ProtoReflect()
		if arm := message.WhichOneof(message.Descriptor().Oneofs().ByName("kind")); arm != nil {
			armNumber = uint32(arm.Number())
		}
	}
	buf = goldenU32(buf, armNumber)

	keys := make([]string, 0, len(f.GetFacts()))
	for k := range f.GetFacts() {
		keys = append(keys, k)
	}

	goldenSortStrings(keys)
	buf = goldenU32(buf, uint32(len(keys)))

	for _, k := range keys {
		buf = goldenLenString(buf, k)
		buf = goldenLenString(buf, f.GetFacts()[k])
	}
	if details := f.GetDetails(); details != nil {
		message := details.ProtoReflect()
		buf = goldenLenBytes(buf, message.GetUnknown())
		if arm := message.WhichOneof(message.Descriptor().Oneofs().ByName("kind")); arm != nil {
			buf = goldenLenBytes(buf, message.Get(arm).Message().GetUnknown())
		} else {
			buf = goldenLenBytes(buf, nil)
		}
	} else {
		buf = goldenLenBytes(buf, nil)
		buf = goldenLenBytes(buf, nil)
	}

	return buf
}

func goldenBuildSnapshot(s *commonpb.CallerSnapshot) []byte {
	var buf []byte
	switch principal := s.GetPrincipal().(type) {
	case *commonpb.CallerSnapshot_Authenticated:
		buf = append(buf, 0x01)
		caller := principal.Authenticated
		id := caller.GetIdentity()
		buf = goldenLenString(buf, id.GetSubject())
		switch src := id.GetSource().(type) {
		case *commonpb.CallerIdentity_Issuer:
			buf = append(buf, 0x01)
			buf = goldenLenString(buf, src.Issuer)
		case *commonpb.CallerIdentity_KeyId:
			buf = append(buf, 0x02)
			buf = goldenLenString(buf, src.KeyId)
		default:
			buf = append(buf, 0x00)
			buf = goldenLenBytes(buf, nil)
		}
		if caller.GetSuperuser() {
			buf = append(buf, 0x01)
		} else {
			buf = append(buf, 0x00)
		}
		buf = goldenAppendScopes(buf, caller.GetScopes())
	case *commonpb.CallerSnapshot_Anonymous:
		buf = append(buf, 0x02)
		buf = goldenAppendScopes(buf, principal.Anonymous.GetScopes())
	case *commonpb.CallerSnapshot_System:
		buf = append(buf, 0x03)
		buf = goldenLenString(buf, principal.System.GetComponent())
	case *commonpb.CallerSnapshot_AuthDisabled:
		buf = append(buf, 0x04)
	default:
		buf = append(buf, 0x00)
	}

	return buf
}

func goldenAppendScopes(buf []byte, values []string) []byte {
	scopes := append([]string(nil), values...)
	goldenSortStrings(scopes)
	buf = goldenU32(buf, uint32(len(scopes)))
	for _, scope := range scopes {
		buf = goldenLenString(buf, scope)
	}

	return buf
}

func goldenBuildPerItem(item *auditpb.AuditItem) []byte {
	var buf []byte
	buf = goldenU32(buf, item.GetOrderIndex())
	buf = goldenU64(buf, item.GetLogSequence())
	buf = goldenLenBytes(buf, item.GetSerializedOrder())

	return buf
}

func goldenU32(buf []byte, v uint32) []byte {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)

	return append(buf, b[:]...)
}

func goldenU64(buf []byte, v uint64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)

	return append(buf, b[:]...)
}

func goldenLenBytes(buf []byte, value []byte) []byte {
	buf = goldenU32(buf, uint32(len(value)))
	buf = append(buf, value...)

	return buf
}

func goldenLenString(buf []byte, s string) []byte {
	return goldenLenBytes(buf, []byte(s))
}

func goldenSortStrings(s []string) {
	// Inline insertion sort to avoid pulling in slices.Sort — keeps the
	// golden helpers self-contained and unmistakably independent of the
	// production code paths.
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j-1] > s[j]; j-- {
			s[j-1], s[j] = s[j], s[j-1]
		}
	}
}

// TestBuildPerItemPayload_CoverageBitsDoNotChangeHash is the EN-1558 acceptance
// criterion: an order that differs only in coverage_bits must produce a
// byte-identical audit per-item payload (and therefore an identical audit hash
// pre-image), because the audited bytes exclude OrderTechnical.
func TestBuildPerItemPayload_CoverageBitsDoNotChangeHash(t *testing.T) {
	t.Parallel()

	mk := func(bits []byte) *raftcmdpb.Order {
		return &raftcmdpb.Order{
			Type: &raftcmdpb.Order_LedgerScoped{
				LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "ledger-a"},
			},
			Technical: &raftcmdpb.OrderTechnical{CoverageBits: bits},
		}
	}

	serialized := marshalOrdersForAudit([]*raftcmdpb.Order{mk([]byte{0b0001})})
	serializedOther := marshalOrdersForAudit([]*raftcmdpb.Order{mk([]byte{0b1111_0000})})

	itemA := &auditpb.AuditItem{OrderIndex: 0, LogSequence: 7, SerializedOrder: serialized[0]}
	itemB := &auditpb.AuditItem{OrderIndex: 0, LogSequence: 7, SerializedOrder: serializedOther[0]}

	require.Equal(t, BuildPerItemPayload(itemA), BuildPerItemPayload(itemB),
		"coverage_bits must not alter the audit business-intent per-item payload")
}

// TestRecomputeProposalHash_AlignsWithFrozenHash proves audit-derived recomputation
// stays byte-identical to the idempotency hash the FSM froze, even when the live
// order carried coverage_bits. The audit stores business-intent bytes; recompute
// unmarshals them and re-hashes via HashOrders (which also excludes technical), so
// the two agree by construction.
func TestRecomputeProposalHash_AlignsWithFrozenHash(t *testing.T) {
	t.Parallel()

	order := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "ledger-a"},
		},
		Technical: &raftcmdpb.OrderTechnical{CoverageBits: []byte{0b1010}},
	}

	// Frozen hash: byte-identical to what HashProposal froze under the idempotency
	// key at apply time (HashOrders is the allocation-per-call twin of HashProposal).
	frozen := processing.HashOrders([]*raftcmdpb.Order{order})

	serialized := marshalOrdersForAudit([]*raftcmdpb.Order{order})
	items := []*auditpb.AuditItem{{OrderIndex: 0, SerializedOrder: serialized[0]}}

	require.Equal(t, frozen, recomputeProposalHash(items),
		"audit-derived recomputation must equal the frozen idempotency hash")
}

// TestBuildPerItemPayload_LegacyBytesVerifyVerbatim proves entries persisted
// BEFORE EN-1558 (whose serialized_order still embeds OrderTechnical) remain
// verifiable: BuildPerItemPayload hashes the stored bytes verbatim, so no
// migration or hash-version bump is required.
func TestBuildPerItemPayload_LegacyBytesVerifyVerbatim(t *testing.T) {
	t.Parallel()

	// Simulate a pre-change entry: the WHOLE order (with Technical) was stored.
	legacyOrder := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "ledger-a"},
		},
		Technical: &raftcmdpb.OrderTechnical{CoverageBits: []byte{0b0011}},
	}
	legacyBytes := legacyOrder.MarshalDeterministicVT(nil)

	item := &auditpb.AuditItem{OrderIndex: 0, LogSequence: 3, SerializedOrder: legacyBytes}

	require.Equal(t, BuildPerItemPayload(item), BuildPerItemPayload(item))
	require.Contains(t, string(item.GetSerializedOrder()), "ledger-a")
	// Legacy bytes DIFFER from new business-intent bytes (they still carry technical),
	// which is exactly why verification hashes stored bytes rather than re-deriving.
	require.NotEqual(t, legacyBytes, marshalOrdersForAudit([]*raftcmdpb.Order{legacyOrder})[0])
}
