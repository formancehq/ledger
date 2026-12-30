package check

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

type checkerCoverageEntry struct {
	prefix, status, pass, note string
}

// checkerCoverage classifies every persisted primary-store prefix. It is the
// source of the coverage matrix in the checker README.
var checkerCoverage = []checkerCoverageEntry{
	{"SubAttrVolume", "verified", "c.compareVolumes", ""},
	{"SubAttrMetadata", "verified", "c.compareMetadata", ""},
	{"SubAttrTransaction", "verified", "c.compareTransactions", ""},
	{"SubAttrLedger", "verified", "folds.ledgerPolicy.compare", "policy fields only; creation timestamp and ledger ID are not covered"},
	{"SubAttrBoundary", "verified", "c.compareBoundaries", "requires a complete audit replay"},
	{"SubAttrReference", "verified", "c.compareReferences", ""},
	{"SubAttrLedgerMetadata", "verified", "folds.ledgerMetadata.compare", ""},
	{"SubAttrSinkConfig", "gap", "", "no checker pass"},
	{"SubAttrNumscriptVersion", "verified", "state.numscripts.compare", ""},
	{"SubAttrNumscriptContent", "verified", "state.numscripts.compare", ""},
	{"SubAttrPreparedQuery", "gap", "", "drives query results; no checker pass"},
	{"SubAttrIndex", "verified", "c.compareIndexes", "registry presence and identity, not readstore contents"},
	{"SubAttrAccountIncarnation", "verified", "incarnationprojection.Verify", "requires a complete audit replay"},
	{"SubCacheGenMeta", "gap", "", "persisted cache metadata; no checker pass"},
	{"SubCacheMeta", "gap", "", "persisted cache metadata; no checker pass"},
	{"SubPLReversions", "verified", "c.compareReversions", ""},
	{"SubPLPreparedQuery", "excluded", "", "reserved range, only cleared on ledger deletion"},
	{"SubPLMirrorSourceHead", "gap", "", "accepted gap in the operator-driven mirror promotion workflow"},
	{"SubPLMirrorStatus", "gap", "", "accepted gap in the operator-driven mirror promotion workflow"},
	{"SubHistoryLog", "verified", "c.replayLogs", ""},
	{"SubHistoryAudit", "verified", "c.verifyAuditHashChain", ""},
	{"SubHistoryAuditItem", "verified", "c.verifyAuditItems", ""},
	{"SubIdempKeys", "verified", "c.compareIdempotencyOutcomes", "present outcomes only; eviction is not audited"},
	{"SubIdempTimeIdx", "gap", "", "eviction time index; no checker pass"},
	{"SubBucketLedgerInfo", "verified", "folds.ledgerPolicy.compare", "policy fields only; creation timestamp and ledger ID are not covered"},
	{"SubBucketSigningKey", "verified", "signing.compare", ""},
	{"SubBucketSigningConfig", "verified", "signing.compare", ""},
	{"SubBucketSinkCursor", "excluded", "", "operational state of external event delivery"},
	{"SubBucketSinkStatus", "excluded", "", "operational state of external event delivery"},
	{"SubBucketMaintenanceMode", "gap", "", "gates write acceptance; no checker pass"},
	{"SubBucketQueryCheckpoint", "verified", "c.compareQueryCheckpoints", ""},
	{"SubBucketNextQueryCheckpointID", "verified", "c.compareQueryCheckpointControls", "requires a complete audit replay"},
	{"SubBucketQueryCheckpointSchedule", "verified", "c.compareQueryCheckpointControls", "requires a complete audit replay"},
	{"SubBucketLastIdempotencyEvictionCutoff", "gap", "", "preload skip hint; no checker pass"},
	{"SubBucketAuditKey", "excluded", "", "root of trust of the audit chain"},
	{"SubGlobLastAppliedTimestamp", "gap", "", "no checker pass"},
	{"SubGlobEventsConfig", "excluded", "", "legacy sink configuration kept for store diagnostics"},
	{"SubGlobClusterConfig", "gap", "", "selects the future audit hash algorithm; no checker pass"},
	{"SubGlobNextLedgerID", "gap", "", "no checker pass"},
	{"SubGlobClusterPolicy", "excluded", "", "operational quotas and TTL"},
	{"SubGlobCapabilityState", "excluded", "", "trusted deployment compatibility state"},
	{"SubGlobLastAppliedIndex", "gap", "", "no checker pass"},
	{"SubGlobPersistedConfig", "gap", "", "no checker pass"},
	{"SubGlobBloom", "gap", "", "blocks are trusted on the restart path; no checker pass"},
	{"SubGlobBloomProjectionSeal", "gap", "", "no checker pass"},
	{"SubTransientBackupJob", "excluded", "", "operational backup job state"},
	{"SubTransientBackupJobHistory", "excluded", "", "operational backup job state"},
	{"SubTransientDrainState", "gap", "", "shutdown barrier; no checker pass"},
	{"SubTransientBackupPublishedDestination", "excluded", "", "operational backup publication metadata"},
}

func TestCheckerCoverageMatrix(t *testing.T) {
	t.Parallel()

	// Each zone must be known, so that a new zone cannot bypass classification.
	zones := map[string]struct{}{
		"BucketZoneAttributes": {}, "BucketZoneCache": {}, "BucketZonePerLedger": {},
		"BucketZoneHistory": {}, "BucketZoneIdempotency": {}, "BucketZoneSettings": {},
		"ZoneClusterRetained": {}, "ZoneClusterTransient": {}, "ZoneClusterPersistent": {},
		"ZoneBucket": {},
	}
	keyspace, err := parser.ParseFile(token.NewFileSet(), "../../storage/dal/keyspace.go", nil, 0)
	require.NoError(t, err)
	var declared []string
	for _, decl := range keyspace.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			value, ok := spec.(*ast.ValueSpec)
			require.True(t, ok)
			for _, name := range value.Names {
				if strings.HasPrefix(name.Name, "Sub") {
					declared = append(declared, name.Name)
				} else if strings.Contains(name.Name, "Zone") {
					require.Contains(t, zones, name.Name, "unknown storage zone")
				}
			}
		}
	}

	executed := checkerExecutedCalls(t)
	classified := make([]string, 0, len(checkerCoverage))
	var matrix strings.Builder
	matrix.WriteString("| Prefix | Status | Pass or justification |\n| --- | --- | --- |\n")
	for _, entry := range checkerCoverage {
		classified = append(classified, entry.prefix)
		detail := entry.note
		switch entry.status {
		case "verified":
			require.Contains(t, executed, entry.pass, "pass of %s is not executed by Check()", entry.prefix)
			detail = "`" + entry.pass + "`"
			if entry.note != "" {
				detail += ": " + entry.note
			}
		case "gap", "excluded":
			require.Empty(t, entry.pass, entry.prefix)
			require.NotEmpty(t, entry.note, entry.prefix)
		default:
			require.Failf(t, "unknown coverage status", "%s: %q", entry.prefix, entry.status)
		}
		fmt.Fprintf(&matrix, "| `%s` | %s | %s |\n", entry.prefix, entry.status, detail)
	}
	require.ElementsMatch(t, declared, classified, "every persisted prefix must be classified exactly once")

	readme, err := os.ReadFile("../../../docs/technical/architecture/subsystems/checker/README.md")
	require.NoError(t, err)
	_, rest, found := strings.Cut(string(readme), "<!-- checker-coverage:begin -->\n")
	require.True(t, found, "coverage matrix start marker is missing")
	committed, _, found := strings.Cut(rest, "<!-- checker-coverage:end -->")
	require.True(t, found, "coverage matrix end marker is missing")
	require.Equal(t, matrix.String(), committed, "coverage matrix is out of date")
}

// checkerExecutedCalls lists the calls statically reachable from Checker.Check.
func checkerExecutedCalls(t *testing.T) map[string]struct{} {
	t.Helper()

	paths, err := filepath.Glob("*.go")
	require.NoError(t, err)
	functions := map[string]*ast.FuncDecl{}
	methods := map[string]*ast.FuncDecl{}
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok {
				continue
			}
			if fn.Recv == nil {
				functions[fn.Name.Name] = fn
			} else if types.ExprString(fn.Recv.List[0].Type) == "*Checker" {
				methods[fn.Name.Name] = fn
			}
		}
	}

	calls := map[string]struct{}{}
	visited := map[*ast.FuncDecl]bool{}
	var visit func(fn *ast.FuncDecl)
	visit = func(fn *ast.FuncDecl) {
		if fn == nil || visited[fn] {
			return
		}
		visited[fn] = true
		ast.Inspect(fn.Body, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			calls[types.ExprString(call.Fun)] = struct{}{}
			switch target := call.Fun.(type) {
			case *ast.Ident:
				visit(functions[target.Name])
			case *ast.SelectorExpr:
				if types.ExprString(target.X) == "c" {
					visit(methods[target.Sel.Name])
				}
			}

			return true
		})
	}
	require.NotNil(t, methods["Check"])
	visit(methods["Check"])

	return calls
}

func TestCheckerFSMVerifiesBucketAuditIndexCreationDate(t *testing.T) {
	t.Parallel()

	machine, store, attrs := newFSMMachine(t)
	id := indexes.AuditID(commonpb.AuditField_AUDIT_FIELD_TIMESTAMP)
	key := indexes.KeyFor("", id).Bytes()
	create := &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
		Payload: &raftcmdpb.SystemScopedOrder_CreateBucketIndex{CreateBucketIndex: &raftcmdpb.CreateIndexOrder{Id: id}},
	}}}
	drop := &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
		Payload: &raftcmdpb.SystemScopedOrder_DropBucketIndex{DropBucketIndex: &raftcmdpb.DropIndexOrder{Id: id}},
	}}}
	readRegistration := func() *commonpb.Index {
		t.Helper()
		reader, err := store.NewDirectReadHandle()
		require.NoError(t, err)
		defer func() { require.NoError(t, reader.Close()) }()
		row, err := attrs.Index.Get(reader, key)
		require.NoError(t, err)

		return row
	}

	applyFSMProposal(t, machine, store, attrs, 1, create.CloneVT())
	first := readRegistration()
	require.NotZero(t, first.GetCreatedAt().GetData())
	require.Empty(t, runFSMCheck(t, store, attrs))

	applyFSMProposal(t, machine, store, attrs, 2, drop)
	require.Nil(t, readRegistration())
	require.Empty(t, runFSMCheck(t, store, attrs))

	applyFSMProposal(t, machine, store, attrs, 3, create.CloneVT())
	current := readRegistration()
	recreatedAt := current.GetCreatedAt().GetData()
	require.Greater(t, recreatedAt, first.GetCreatedAt().GetData())
	require.Empty(t, runFSMCheck(t, store, attrs))

	for _, tc := range []struct {
		name string
		at   *commonpb.Timestamp
	}{
		{"missing", nil},
		{"zero", &commonpb.Timestamp{}},
		{"altered", &commonpb.Timestamp{Data: recreatedAt + 1}},
		{"previous incarnation", first.GetCreatedAt()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := current.CloneVT()
			row.CreatedAt = tc.at
			batch := store.OpenWriteSession()
			_, err := attrs.Index.Set(batch, key, row)
			require.NoError(t, err)
			require.NoError(t, batch.Commit())

			findings := runFSMCheck(t, store, attrs)
			require.Len(t, findings, 1, "only the registry timestamp was changed")
			require.Equal(t, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INDEX_MISMATCH, findings[0].GetErrorType())
			require.Contains(t, findings[0].GetMessage(), `id "audit:timestamp"`)
			require.Contains(t, findings[0].GetMessage(), fmt.Sprintf("stored CreatedAt=%d (present=%t)", tc.at.GetData(), tc.at != nil))
			require.Contains(t, findings[0].GetMessage(), fmt.Sprintf("audit-derived CreatedAt=%d", recreatedAt))
		})
	}
}
