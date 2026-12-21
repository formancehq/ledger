package numscript

import (
	"fmt"
	"math/big"

	"github.com/holiman/uint256"

	numscriptlib "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// PostingProjection is the prepared view of one VM posting. The amount is
// borrowed from the VM result and must be treated as read-only.
type PostingProjection struct {
	Debit  domain.VolumeKey
	Credit domain.VolumeKey
	Amount *big.Int
}

// WalkPostings projects and validates a posting immediately before visiting it.
// A visitor failure takes precedence over conversion failures in later postings.
func WalkPostings(ledger string, postings []numscriptlib.Posting, visit func(PostingProjection, uint256.Int) domain.Describable) domain.Describable {
	for index, posting := range postings {
		effect, failure := projectPosting(ledger, posting)
		if failure != nil {
			return failure
		}
		amount, failure := effect.ledgerAmount(uint64(index))
		if failure != nil {
			return failure
		}
		if failure := visit(effect, amount); failure != nil {
			return failure
		}
	}

	return nil
}

// projectPosting selects the Ledger volume cells touched by a VM posting.
// Ledger supports asset colors, but has no volume key for a scoped posting.
func projectPosting(ledger string, posting numscriptlib.Posting) (PostingProjection, domain.Describable) {
	if posting.SourceScope != "" || posting.DestinationScope != "" {
		return PostingProjection{}, domain.ErrScopedBalanceUnsupported
	}

	debit, credit := domain.ProjectPostingKeys(ledger, posting.Source, posting.Destination, posting.Asset, posting.Color, nil)

	return PostingProjection{Debit: debit, Credit: credit, Amount: posting.Amount}, nil
}

func (p PostingProjection) ledgerAmount(index uint64) (uint256.Int, domain.Describable) {
	var amount uint256.Int
	if p.Amount == nil {
		return amount, &domain.ErrInvalidExecutionPlan{Reason_: "Numscript posting has no amount"}
	}
	if p.Amount.Sign() < 0 {
		text := p.Amount.String()

		return amount, domain.NewNumscriptExecution(
			fmt.Sprintf("posting %d has negative amount %s", index, text),
			&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptPostingNegativeAmount{
				NumscriptPostingNegativeAmount: &commonpb.NumscriptPostingNegativeAmountDetails{
					PostingIndex: &index, Amount: &text,
				},
			}},
		)
	}
	if amount.SetFromBig(p.Amount) {
		text := p.Amount.String()

		return amount, domain.NewNumscriptExecution(
			fmt.Sprintf("posting %d amount %s exceeds 256 bits", index, text),
			&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptPostingAmountOverflow{
				NumscriptPostingAmountOverflow: &commonpb.NumscriptPostingAmountOverflowDetails{
					PostingIndex: &index, Amount: &text,
				},
			}},
		)
	}

	return amount, nil
}

func (p PostingProjection) LedgerPosting(amount *uint256.Int) *commonpb.Posting {
	return &commonpb.Posting{
		Source:      p.Debit.Account,
		Destination: p.Credit.Account,
		Amount:      commonpb.NewUint256(amount),
		Asset:       p.Debit.Asset,
		Color:       p.Debit.Color,
	}
}
