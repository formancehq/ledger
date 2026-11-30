package main

import (
	"log"
	"os"
	"strings"

	"github.com/formancehq/ledger/v3/pkg/scenario"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/block"
	_ "github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/block/gaming"
	_ "github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/block/lending"
	_ "github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/block/marketplace"
	_ "github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/block/multicurrency"
	_ "github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/block/payroll"
	_ "github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/block/subscription"
)

// The blank imports above register all scenario blocks via init().
func main() {
	log.Println("composer: scenario_blocks")

	ctx, cancel := internal.SingletonContext()
	defer cancel()
	client, conn, err := internal.NewClient()
	if err != nil {
		log.Printf("error creating client: %s", err)

		return
	}
	defer func() { _ = conn.Close() }()

	// SCENARIO env var selects which scenarios to run.
	// Empty or "all" runs everything. Comma-separated for multiple scenarios.
	// Example: SCENARIO=marketplace,gaming
	scenarioEnv := os.Getenv("SCENARIO")

	var groups []*scenario.BlockGroup
	switch scenarioEnv {
	case "", "all":
		groups = block.All()
		log.Printf("composer: scenario_blocks: running all groups from %v", block.Scenarios())
	default:
		for name := range strings.SplitSeq(scenarioEnv, ",") {
			name = strings.TrimSpace(name)
			selected := block.ForScenario(name)
			if len(selected) == 0 {
				log.Printf("composer: scenario_blocks: unknown scenario %q (available: %v)", name, block.Scenarios())

				continue
			}
			groups = append(groups, selected...)
		}
		log.Printf("composer: scenario_blocks: SCENARIO=%q → %d groups selected", scenarioEnv, len(groups)) // #nosec G706 -- quoting escapes control characters.
	}

	block.RunLoop(ctx, client, groups)
}
