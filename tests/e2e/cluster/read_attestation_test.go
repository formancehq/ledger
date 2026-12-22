//go:build e2e

package cluster

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"math/big"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/formancehq/ledger/v3/internal/domain/crypto/signing"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	"github.com/formancehq/ledger/v3/pkg/testserver"
	"github.com/formancehq/ledger/v3/tests/e2e/testutil"
)

// EN-1873: a BatchAggregateVolumes response carries the serving node's
// signature over the request items, the results and the cut, anchored in the
// audit chain. A verifier needs only the public key from Discovery.
var _ = Describe("Read attestation", Ordered, func() {
	const (
		pspLedger     = "attest-psp"
		productLedger = "attest-product"
		asset         = "USD/2"
	)

	var (
		ctx       context.Context
		client    servicepb.BucketServiceClient
		publicKey ed25519.PublicKey
		keyID     string
	)

	items := []*servicepb.AggregateVolumesItem{
		{Ledger: pspLedger, Filter: actions.AddressPrefixFilter("psp:"), CollapseColors: true},
		{Ledger: productLedger, Filter: actions.AddressPrefixFilter("product:"), CollapseColors: true},
	}

	BeforeAll(func() {
		seed := make([]byte, ed25519.SeedSize)
		_, err := rand.Read(seed)
		Expect(err).To(Succeed())

		var node *testutil.ServiceWithClient
		ctx, node = testutil.SetupSingleNode(testserver.WithResponseSigningKey(writeTestSeedFile(seed)))
		client = node.Client

		for _, name := range []string{pspLedger, productLedger} {
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateLedgerAction(name, nil)))
			Expect(err).To(Succeed())
		}
		_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest("",
			actions.CreateForceTransactionAction(pspLedger, []*commonpb.Posting{
				actions.NewPosting("world", "psp:cash", big.NewInt(100), asset),
			}, nil),
			actions.CreateForceTransactionAction(productLedger, []*commonpb.Posting{
				actions.NewPosting("world", "product:cash", big.NewInt(100), asset),
			}, nil),
		))
		Expect(err).To(Succeed())

		discovery, err := client.Discovery(ctx, &servicepb.DiscoveryRequest{})
		Expect(err).To(Succeed())
		Expect(discovery.GetResponseSigningKeys()).To(HaveLen(1))
		key := discovery.GetResponseSigningKeys()[0]
		Expect(key.GetAlgorithm()).To(Equal(signaturepb.Algorithm_ALGORITHM_ED25519))
		keyID = key.GetKeyId()
		Expect(keyID).NotTo(BeEmpty())
		publicKey = ed25519.PublicKey(key.GetPublicKey())
		Expect(publicKey).To(Equal(ed25519.NewKeyFromSeed(seed).Public()))
	})

	read := func() (*servicepb.BatchAggregateVolumesResponse, *servicepb.ReadAttestation) {
		GinkgoHelper()
		resp, err := client.BatchAggregateVolumes(ctx, &servicepb.BatchAggregateVolumesRequest{Items: items})
		Expect(err).To(Succeed())
		Expect(resp.GetAttestation().GetKeyId()).To(Equal(keyID))
		Expect(signing.VerifyReadAttestation(resp.GetAttestation(), publicKey)).To(Succeed())

		var attestation servicepb.ReadAttestation
		Expect(attestation.UnmarshalVT(resp.GetAttestation().GetPayload())).To(Succeed())

		return resp, &attestation
	}

	It("signs the request, the results and the cut with the Discovery key", func() {
		resp, attestation := read()

		Expect(attestation.GetItems()).To(HaveLen(len(items)))
		for i := range items {
			Expect(attestation.GetItems()[i].EqualVT(items[i])).To(BeTrue(), "item %d", i)
		}
		Expect(attestation.GetResults()).To(HaveLen(len(resp.GetResults())))
		for i := range resp.GetResults() {
			Expect(attestation.GetResults()[i].EqualVT(resp.GetResults()[i])).To(BeTrue(), "result %d", i)
		}
		Expect(attestation.GetLogSequence()).To(Equal(resp.GetLogSequence()))
		Expect(attestation.GetAuditSequence()).To(Equal(resp.GetAuditSequence()))
		Expect(attestation.GetAuditHash()).To(Equal(resp.GetAuditHash()))
		Expect(attestation.GetClusterId()).NotTo(BeEmpty())
		Expect(attestation.GetSignedAt()).NotTo(BeNil())
	})

	It("anchors the cut in the audit chain", func() {
		resp, _ := read()
		Expect(resp.GetAuditSequence()).NotTo(BeZero())
		Expect(resp.GetAuditHash()).NotTo(BeEmpty())

		head, err := client.GetAuditEntry(ctx, &servicepb.GetAuditEntryRequest{Sequence: resp.GetAuditSequence()})
		Expect(err).To(Succeed())
		Expect(head.GetHash()).To(Equal(resp.GetAuditHash()), "audit_hash is the hash of the entry at audit_sequence")

		// The entry that recorded the last log is at or before the head; a
		// rejected proposal can add entries without logs after it.
		covered := false
		for seq := resp.GetAuditSequence(); seq > 0 && !covered; seq-- {
			entry, err := client.GetAuditEntry(ctx, &servicepb.GetAuditEntryRequest{Sequence: seq})
			Expect(err).To(Succeed())
			for _, item := range entry.GetItems() {
				if item.GetLogSequence() == resp.GetLogSequence() {
					covered = true
				}
			}
		}
		Expect(covered).To(BeTrue(), "the audit chain up to audit_sequence records log_sequence %d", resp.GetLogSequence())
	})

	It("makes a dropped source or an altered result detectable", func() {
		resp, attestation := read()

		dropped := attestation.CloneVT()
		dropped.Items = dropped.GetItems()[:1]
		dropped.Results = dropped.GetResults()[:1]
		payload, err := dropped.MarshalVT()
		Expect(err).To(Succeed())
		forged := resp.GetAttestation().CloneVT()
		forged.Payload = payload
		Expect(signing.VerifyReadAttestation(forged, publicKey)).To(MatchError(ContainSubstring("verification failed")))

		altered := attestation.CloneVT()
		Expect(altered.GetResults()).NotTo(BeEmpty())
		Expect(altered.GetResults()[0].GetVolumes()).NotTo(BeEmpty())
		amount := altered.GetResults()[0].GetVolumes()[0].GetInput().GetMagnitude()
		Expect(amount).NotTo(BeEmpty())
		amount[0] ^= 1 // Only the aggregate changes; request and cut stay fixed.
		payload, err = altered.MarshalVT()
		Expect(err).To(Succeed())
		forged.Payload = payload
		Expect(signing.VerifyReadAttestation(forged, publicKey)).To(MatchError(ContainSubstring("verification failed")))
	})

	It("cannot pass for a signed response log", func() {
		resp, _ := read()
		envelope := resp.GetAttestation()
		asLog := &signaturepb.SignedLog{KeyId: envelope.GetKeyId(), Signature: envelope.GetSignature(), Payload: envelope.GetPayload()}
		Expect(signing.VerifyResponseSignature(asLog, publicKey)).To(HaveOccurred())
	})
})
