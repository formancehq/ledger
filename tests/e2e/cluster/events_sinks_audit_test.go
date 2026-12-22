//go:build e2e && (clickhouse || databricks || nats)

package cluster

import (
	"encoding/json"

	. "github.com/onsi/gomega"
)

func expectSinkAuditLogs(g Gomega, payloads []string, name string) {
	var created, transaction bool
	for _, payload := range payloads {
		var event struct {
			Version string `json:"version"`
			Audit   struct {
				Sequence uint64 `json:"sequence"`
			} `json:"audit"`
			Logs []struct {
				Payload struct {
					CreateLedger struct {
						Name string `json:"name"`
					} `json:"createLedger"`
					Apply struct {
						LedgerName string `json:"ledgerName"`
						Log        struct {
							Type string `json:"type"`
						} `json:"log"`
					} `json:"apply"`
				} `json:"payload"`
			} `json:"logs"`
		}
		g.Expect(json.Unmarshal([]byte(payload), &event)).To(Succeed())
		g.Expect(event.Version).To(Equal("1"))
		g.Expect(event.Audit.Sequence).To(BeNumerically(">", 0))
		for _, log := range event.Logs {
			created = created || log.Payload.CreateLedger.Name == name
			transaction = transaction || (log.Payload.Apply.LedgerName == name && log.Payload.Apply.Log.Type == "NEW_TRANSACTION")
		}
	}
	g.Expect(created).To(BeTrue(), "expected the audit envelope with ledger creation for %s", name)
	g.Expect(transaction).To(BeTrue(), "expected the audit envelope with a transaction for %s", name)
}
