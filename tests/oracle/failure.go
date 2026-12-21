package oracle

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// A business rejection carries typed failure details: a code naming the
// failure and the facts the API exposes for it. The model builds them from the
// FailureDetails contract in common.proto, and the reason is the one the
// code's variant declares, so a reason and its details can never disagree. A
// technical rejection (maintenance, preload, stale inputs, an unclassified
// Numscript fault) has a reason and no details.

// rejection is a predicted refusal. Nil means no refusal.
type rejection struct {
	reason  string
	details *commonpb.FailureDetails
}

// refuse is a business refusal with code and its facts, keyed by their JSON
// names. Every fact the variant declares must be given; an unknown code or
// fact is a model bug.
func refuse(code string, facts map[string]string) *rejection {
	details := commonpb.MustFailureDetails(code, facts)
	if err := commonpb.ValidateRequiredFailureFacts(details); err != nil {
		panic("oracle: " + err.Error())
	}

	return &rejection{reason: reasonOf(details), details: details}
}

// refuseTechnical is a refusal with no business details.
func refuseTechnical(reason string) *rejection {
	return &rejection{reason: reason}
}

// reasonOf is the reason a failure's variant declares, in the domain's
// vocabulary ("INSUFFICIENT_FUNDS").
func reasonOf(details *commonpb.FailureDetails) string {
	return strings.TrimPrefix(commonpb.FailureDetailsReason(details).String(), "ERROR_REASON_")
}

// order is the refused order's outcome.
func (r *rejection) order() OrderResult {
	return OrderResult{Reason: r.reason, Details: r.details}
}

// bulk is the outcome of a bulk refused on g, with orders the outcomes so far.
func (r *rejection) bulk(g GlobalState, orders []OrderResult) ApplyResult {
	return ApplyResult{Reason: r.reason, Details: r.details, State: g, Orders: orders}
}

// refuseValidator is the refusal a domain validator returned. The oracle
// takes the validators' verdicts from the server, and their details with them;
// a refusal with no audited variant (a filter compile error) has none.
func refuseValidator(err domain.Describable) *rejection {
	r := &rejection{reason: err.Reason()}
	if typed, ok := err.(domain.SerializableError); ok {
		r.details = typed.FailureDetails()
	}

	return r
}

// accountMetadataRejection is a metadata key or value refusal raised for an
// account's metadata: the account-scoped variant of the same failure.
func accountMetadataRejection(account, key string, err domain.SerializableError) *rejection {
	switch commonpb.FailureDetailsCode(err.FailureDetails()) {
	case "METADATA_KEY_EMPTY":
		return refuse("ACCOUNT_METADATA_KEY_EMPTY", map[string]string{"account": account})
	case "METADATA_KEY_INVALID_CHAR":
		return refuse("ACCOUNT_METADATA_KEY_INVALID_CHAR", map[string]string{"key": key, "account": account})
	case "METADATA_VALUE_CONTAINS_NULL_BYTE":
		return refuse("ACCOUNT_METADATA_VALUE_CONTAINS_NULL_BYTE", map[string]string{"key": key, "account": account})
	default:
		return refuseValidator(err)
	}
}

func transactionNotFound(id uint64) *rejection {
	return refuse("TRANSACTION_NOT_FOUND", map[string]string{"transactionId": strconv.FormatUint(id, 10)})
}

// metadataNotFound names the entity a delete missed: an account address, a
// transaction id in decimal, or a ledger name.
func metadataNotFound(target, key string) *rejection {
	return refuse("METADATA_NOT_FOUND", map[string]string{"target": target, "key": key})
}

func accountTypeConflict(pattern string, existing TypeState) *rejection {
	return refuse("ACCOUNT_TYPE_CONFLICT", map[string]string{
		"pattern": pattern, "existingName": existing.Name, "existingPattern": existing.Pattern,
	})
}

// equal reports whether two refusals carry the same reason and details.
func (r *rejection) equal(o *rejection) bool {
	if r == nil || o == nil {
		return r == o
	}

	return r.reason == o.reason && r.details.EqualVT(o.details)
}

// key identifies a refusal for verdict deduplication.
func (r *rejection) key() string {
	if r == nil {
		return ""
	}

	return r.reason + "/" + commonpb.FailureDetailsCode(r.details) + fmt.Sprint(commonpb.FailureDetailsFacts(r.details))
}

// Reason is the refusal's reason, empty for none.
func (r *rejection) Reason() string {
	if r == nil {
		return ""
	}

	return r.reason
}
