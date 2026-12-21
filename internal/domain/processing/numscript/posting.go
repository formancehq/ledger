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

// ProjectPosting selects the Ledger volume cells touched by a VM posting.
// Ledger supports asset colors, but has no volume key for a scoped posting.
func ProjectPosting(ledger string, posting numscriptlib.Posting) (PostingProjection, domain.Describable) {
	if posting.SourceScope != "" || posting.DestinationScope != "" {
		return PostingProjection{}, domain.ErrScopedBalanceUnsupported
	}

	debit, credit := domain.ProjectPostingKeys(ledger, posting.Source, posting.Destination, posting.Asset, posting.Color, nil)

	return PostingProjection{Debit: debit, Credit: credit, Amount: posting.Amount}, nil
}

// LedgerPosting checks that the projected VM amount fits Ledger's posting
// representation. Apply calls it in posting order before reading the debit.
func (p PostingProjection) LedgerPosting(index uint64) (*commonpb.Posting, uint256.Int, domain.Describable) {
	var amount uint256.Int
	if p.Amount.Sign() < 0 {
		text := p.Amount.String()

		return nil, amount, domain.NewNumscriptExecution(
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

		return nil, amount, domain.NewNumscriptExecution(
			fmt.Sprintf("posting %d amount %s exceeds 256 bits", index, text),
			&commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptPostingAmountOverflow{
				NumscriptPostingAmountOverflow: &commonpb.NumscriptPostingAmountOverflowDetails{
					PostingIndex: &index, Amount: &text,
				},
			}},
		)
	}

	return &commonpb.Posting{
		Source:      p.Debit.Account,
		Destination: p.Credit.Account,
		Amount:      commonpb.NewUint256(&amount),
		Asset:       p.Debit.Asset,
		Color:       p.Debit.Color,
	}, amount, nil
}
