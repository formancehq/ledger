package main

import (
	"testing"

	"github.com/stretchr/testify/require"
	"hegel.dev/go/hegel"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

func TestGeneratedConfigChangeLegalMenus(t *testing.T) {
	t.Parallel()
	seen := map[string]bool{}
	hegel.Test(t, func(tc *hegel.T) {
		src := generation.NewSource(tc)
		// The applied config draws from the same menus, so a draw can hit the
		// applied value and must be moved off it.
		bloom := func() *commonpb.BloomTypeConfig {
			fp := map[string]float64{"0.001": 0.001, "0.01": 0.01, "0.05": 0.05}[generation.Choice(src, fpRateOptions)]

			return &commonpb.BloomTypeConfig{ExpectedKeys: uint64(generation.Choice(src, keysOptions)), FpRate: fp} // #nosec G115 -- keysOptions lists positive counts.
		}
		current := &commonpb.ClusterConfig{
			RotationThreshold: uint64(generation.Choice(src, rotationOptions)), // #nosec G115 -- rotationOptions lists positive thresholds.
			BloomVolumes:      bloom(), BloomMetadata: bloom(), BloomReferences: bloom(),
			BloomLedgers: bloom(), BloomTransactions: bloom(),
		}
		change := pickChange(src, current)
		seen[change.kind] = true
		require.False(tc, change.predicate(current), "the change must differ from the applied config")

		next := &commonpb.ClusterConfig{
			RotationThreshold: current.GetRotationThreshold(),
			BloomVolumes:      &commonpb.BloomTypeConfig{}, BloomMetadata: &commonpb.BloomTypeConfig{}, BloomReferences: &commonpb.BloomTypeConfig{},
			BloomLedgers: &commonpb.BloomTypeConfig{}, BloomTransactions: &commonpb.BloomTypeConfig{},
		}
		switch change.kind {
		case "rotationThreshold":
			require.Equal(tc, "cache", change.category)
			require.Contains(tc, rotationOptions, change.value)
			require.Equal(tc, map[string]any{"cache": map[string]any{"rotationThreshold": change.value}}, change.spec)
			next.RotationThreshold = uint64(change.value.(int32)) // #nosec G115 -- the fixture checks membership in the positive rotation options.
		case "bloomExpectedKeys":
			require.Contains(tc, bloomCategories, change.category)
			require.Contains(tc, keysOptions, change.value)
			require.Equal(tc, map[string]any{"bloom": map[string]any{change.category: map[string]any{"expectedKeys": change.value}}}, change.spec)
			bloomForCategory(next, change.category).ExpectedKeys = uint64(change.value.(int64)) // #nosec G115 -- the fixture checks membership in the positive key count options.
		case "bloomFPRate":
			require.Contains(tc, bloomCategories, change.category)
			require.Contains(tc, fpRateOptions, change.value)
			require.Equal(tc, map[string]any{"bloom": map[string]any{change.category: map[string]any{"fpRate": change.value}}}, change.spec)
			require.False(tc, change.predicate(next), "an unset FP rate must not satisfy the predicate")
			bloomForCategory(next, change.category).FpRate = map[string]float64{"0.001": 0.001, "0.01": 0.01, "0.05": 0.05}[change.value.(string)]
		default:
			tc.Fatalf("unexpected change kind %q", change.kind)
		}
		require.True(tc, change.predicate(next))
	}, hegel.WithProfile("base"), hegel.WithBackend(hegel.BackendDefault), hegel.WithDatabase(""), hegel.WithSeed(42), hegel.WithTestCases(100), hegel.WithPhases(hegel.PhaseGenerate))
	for _, kind := range []string{"rotationThreshold", "bloomExpectedKeys", "bloomFPRate"} {
		require.True(t, seen[kind], "seeded run must exercise %s", kind)
	}
}
