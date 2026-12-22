//go:build e2e && databricks

package cluster

import (
	"context"
	"database/sql"
	"fmt"
	"math/big"
	"os"
	"time"

	_ "github.com/databricks/databricks-sql-go"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	"github.com/formancehq/ledger/v3/tests/e2e/testutil"
)

var _ = Describe("Events Sinks Databricks", Ordered, func() {
	var (
		ctx    context.Context
		client servicepb.BucketServiceClient

		dbHost     string
		dbHTTPPath string
		dbToken    string
		dbCatalog  string
		dbSchema   string
	)

	const (
		table = "ledger_audit_events_e2e"
	)

	BeforeAll(func() {
		dbHost = os.Getenv("DATABRICKS_HOST")
		dbHTTPPath = os.Getenv("DATABRICKS_HTTP_PATH")
		dbToken = os.Getenv("DATABRICKS_TOKEN")
		dbCatalog = os.Getenv("DATABRICKS_CATALOG")
		dbSchema = os.Getenv("DATABRICKS_SCHEMA")

		if dbHost == "" || dbHTTPPath == "" || dbToken == "" || dbCatalog == "" || dbSchema == "" {
			Skip("Databricks e2e test requires DATABRICKS_HOST, DATABRICKS_HTTP_PATH, DATABRICKS_TOKEN, DATABRICKS_CATALOG, and DATABRICKS_SCHEMA environment variables")
		}

		// Start single-node ledger server
		var node *testutil.ServiceWithClient
		ctx, node = testutil.SetupSingleNode()
		client = node.Client
	})

	AfterAll(func() {
		// Clean up test table
		if dbHost == "" {
			return
		}

		dsn := fmt.Sprintf("token:%s@%s:443%s?catalog=%s&schema=%s",
			dbToken, dbHost, dbHTTPPath, dbCatalog, dbSchema,
		)

		db, err := sql.Open("databricks", dsn)
		if err != nil {
			return
		}
		defer func() { _ = db.Close() }()

		qualifiedTable := fmt.Sprintf("%s.%s.%s", dbCatalog, dbSchema, table)
		_, _ = db.Exec(fmt.Sprintf("DROP TABLE IF EXISTS %s", qualifiedTable))
	})

	It("Should deliver events to Databricks when transactions are created", func() {
		// Add Databricks sink via Apply
		_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", addEventsSinkAction(&commonpb.SinkConfig{
			Name:         "databricks-e2e",
			BatchSize:    10,
			BatchDelayMs: 500,
			Type: &commonpb.SinkConfig_Databricks{
				Databricks: &commonpb.DatabricksSinkConfig{
					ServerHostname: dbHost,
					HttpPath:       dbHTTPPath,
					Auth:           &commonpb.DatabricksSinkConfig_Token{Token: dbToken},
					Catalog:        dbCatalog,
					Schema:         dbSchema,
					Table:          table,
					Port:           443,
				},
			},
		})))
		Expect(err).To(Succeed())

		// Create a ledger
		_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateLedgerAction("db-test", nil)))
		Expect(err).To(Succeed())

		// Create a transaction (force=true to bypass balance checks)
		_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateForceTransactionAction("db-test",
			[]*commonpb.Posting{
				actions.NewPosting("world", "bank", big.NewInt(1000), "USD"),
			},
			nil,
		)))
		Expect(err).To(Succeed())

		// Query Databricks and verify events arrived
		dsn := fmt.Sprintf("token:%s@%s:443%s?catalog=%s&schema=%s",
			dbToken, dbHost, dbHTTPPath, dbCatalog, dbSchema,
		)

		db, dbErr := sql.Open("databricks", dsn)
		Expect(dbErr).To(Succeed())
		defer func() { _ = db.Close() }()

		qualifiedTable := fmt.Sprintf("%s.%s.%s", dbCatalog, dbSchema, table)

		var rows []string
		Eventually(func(g Gomega) {
			result, err := db.QueryContext(context.Background(),
				fmt.Sprintf("SELECT data FROM %s ORDER BY audit_sequence", qualifiedTable))
			if err != nil {
				g.Expect(err).To(Succeed())
				return
			}
			defer func() { _ = result.Close() }()

			rows = nil
			for result.Next() {
				var row string
				g.Expect(result.Scan(&row)).To(Succeed())
				rows = append(rows, row)
			}
			g.Expect(result.Err()).To(Succeed())
			expectSinkAuditLogs(g, rows, "db-test")
		}).Within(30 * time.Second).ProbeEvery(2 * time.Second).Should(Succeed())

		// Verify sink status shows healthy
		Eventually(func(g Gomega) {
			resp, err := client.GetEventsSinks(ctx, &servicepb.GetEventsSinksRequest{})
			g.Expect(err).To(Succeed())
			g.Expect(resp.Sinks).To(HaveLen(1))
			g.Expect(resp.Sinks[0].Name).To(Equal("databricks-e2e"))

			if len(resp.SinkStatuses) > 0 {
				for _, st := range resp.SinkStatuses {
					if st.SinkName == "databricks-e2e" {
						g.Expect(st.Error).To(BeNil(), "sink should have no error")
					}
				}
			}
		}).Within(10 * time.Second).ProbeEvery(1 * time.Second).Should(Succeed())
	})
})
