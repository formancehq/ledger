// Package capabilities contains the deterministic contract used to gate
// rolling Raft protocol changes. It deliberately has no node-local state and
// no network or storage dependency: callers provide the committed policy and
// a snapshot of membership evidence.
package capabilities

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/formancehq/ledger/v3/internal/pkg/proposals"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// CapabilityID is the stable numeric identity of a consensus capability.
// The wire representation remains uint32 at protobuf and Raft JSON boundaries.
type CapabilityID uint32

const (
	StrictAccountTypes        CapabilityID = 1
	StrictSigningKeyCreate    CapabilityID = 2
	RevertReversePostingOrder CapabilityID = 3
	TransactionUpdatedAt      CapabilityID = 6
)

// UnifiedClusterConfig fences policy controls from legacy config updates.
const UnifiedClusterConfig CapabilityID = CapabilityID(commonpb.UnifiedClusterConfigCapabilityID)

// PreparedProposal reports the semantic dependencies stamped by PrepareProposal.
type PreparedProposal struct {
	required []CapabilityID
}

// RequiredCapabilities returns a defensive copy of the derived declaration.
func (p PreparedProposal) RequiredCapabilities() []CapabilityID {
	return slices.Clone(p.required)
}

// SupportedIDs is the immutable capability set implemented by this binary.
func SupportedIDs() []CapabilityID {
	return []CapabilityID{StrictAccountTypes, StrictSigningKeyCreate, RevertReversePostingOrder, UnifiedClusterConfig, TransactionUpdatedAt}
}

func MembershipRequiredIDs(policy *commonpb.ClusterPolicy) []uint32 {
	var required []uint32
	for _, activation := range policy.GetCapabilityActivations() {
		if activation.GetActive() {
			required = append(required, activation.GetId())
		}
	}
	slices.Sort(required)

	return required
}

type MemberRole uint8

const (
	Voter MemberRole = iota + 1
	Learner
)

type Member struct {
	NodeID       uint64
	InstanceID   []byte
	Role         MemberRole
	Reachable    bool
	Capabilities []CapabilityID
}

type State struct {
	Activations map[CapabilityID]bool
}

type Blocker struct {
	NodeID uint64
	Role   MemberRole
	Reason string
}

type Decision struct {
	Allowed  bool
	Reason   string
	Blockers []Blocker
}

func ValidateMembers(members []Member) error {
	seen := make(map[uint64][]byte, len(members))
	for _, member := range members {
		if member.NodeID == 0 || (member.Role != Voter && member.Role != Learner) {
			return fmt.Errorf("%w: invalid member %d", ErrInvalidState, member.NodeID)
		}
		identity := bytes.Clone(member.InstanceID)
		if previous, ok := seen[member.NodeID]; ok && !bytes.Equal(previous, identity) {
			return fmt.Errorf("%w: node %d has multiple incarnations", ErrInvalidState, member.NodeID)
		}
		if _, err := Normalize(member.Capabilities); err != nil {
			return fmt.Errorf("%w: node %d has invalid capability evidence: %w", ErrInvalidState, member.NodeID, err)
		}
		seen[member.NodeID] = identity
	}

	return nil
}

var (
	ErrInvalidState          = errors.New("invalid capability state")
	ErrInvalidDeclaration    = errors.New("invalid capability declaration")
	ErrActivationPending     = errors.New("capability activation is pending")
	ErrCapabilityUnsupported = errors.New("capability is unsupported by a cluster member")
)

// RequiresStrictAccountTypes identifies orders whose metadata may need the
// marked validation rule. It depends only on the replicated order shape.
func RequiresStrictAccountTypes(order *raftcmdpb.Order) bool {
	apply := order.GetLedgerScoped().GetApply()

	return apply.GetCreateTransaction() != nil || apply.GetExecuteNumscript() != nil
}

// RequiresStrictSigningKeyCreate identifies signing-key registrations.
func RequiresStrictSigningKeyCreate(order *raftcmdpb.Order) bool {
	return order.GetSystemScoped().GetRegisterSigningKey() != nil
}

// RequiresRevertReversePostingOrder identifies the persisted per-order marker.
func RequiresRevertReversePostingOrder(order *raftcmdpb.Order) bool {
	return order.GetLedgerScoped().GetApply().GetRevertTransaction() != nil
}

func UnifiedClusterConfigActive(policy *commonpb.ClusterPolicy) bool {
	return FromPolicy(policy).Activations[UnifiedClusterConfig]
}

// UpdatesExistingTransaction identifies orders that rewrite the state of a
// transaction created by an earlier order.
func UpdatesExistingTransaction(order *raftcmdpb.Order) bool {
	ledgerScoped := order.GetLedgerScoped()
	apply := ledgerScoped.GetApply()
	if apply.GetRevertTransaction() != nil ||
		targetsTransaction(apply.GetAddMetadata().GetTarget()) ||
		targetsTransaction(apply.GetDeleteMetadata().GetTarget()) {
		return true
	}
	entry := ledgerScoped.GetMirrorIngest().GetEntry()

	return entry.GetRevertedTransaction() != nil ||
		targetsTransaction(entry.GetSavedMetadata().GetTarget()) ||
		targetsTransaction(entry.GetDeletedMetadata().GetTarget())
}

func targetsTransaction(target *commonpb.Target) bool {
	_, ok := target.GetTarget().(*commonpb.Target_TransactionId)

	return ok
}

// Requires reports whether order may need the marked apply rule of id.
func Requires(id CapabilityID, order *raftcmdpb.Order) bool {
	switch id {
	case StrictAccountTypes:
		return RequiresStrictAccountTypes(order)
	case StrictSigningKeyCreate:
		return RequiresStrictSigningKeyCreate(order)
	case RevertReversePostingOrder:
		return RequiresRevertReversePostingOrder(order)
	case TransactionUpdatedAt:
		return UpdatesExistingTransaction(order)
	default:
		return false
	}
}

// PrepareProposal stamps all semantic dependencies, regardless of activation.
// It is used by tests that construct a committed proposal directly.
func PrepareProposal(proposal *raftcmdpb.Proposal) (PreparedProposal, error) {
	if proposal == nil {
		return PreparedProposal{}, fmt.Errorf("%w: nil proposal", ErrInvalidDeclaration)
	}
	proposal.RequiredCapabilities = nil
	var required []CapabilityID
	if slices.ContainsFunc(proposals.BatchOrders(proposal), RequiresStrictAccountTypes) {
		required = append(required, StrictAccountTypes)
	}
	if slices.ContainsFunc(proposals.BatchOrders(proposal), RequiresStrictSigningKeyCreate) {
		required = append(required, StrictSigningKeyCreate)
	}
	if slices.ContainsFunc(proposals.BatchOrders(proposal), RequiresRevertReversePostingOrder) {
		required = append(required, RevertReversePostingOrder)
	}
	if proposal.GetSetClusterPolicy().GetPolicy().GetTechnicalConfigPresent() {
		required = append(required, UnifiedClusterConfig)
	}
	if slices.ContainsFunc(proposals.BatchOrders(proposal), UpdatesExistingTransaction) {
		required = append(required, TransactionUpdatedAt)
	}
	proposal.RequiredCapabilities = IDsAsUint32(required)

	return PreparedProposal{required: required}, nil
}

func (s State) Validate() error {
	return nil
}

func FromPolicy(policy *commonpb.ClusterPolicy) State {
	s := State{Activations: make(map[CapabilityID]bool)}
	if policy == nil {
		return s
	}
	for _, activation := range policy.GetCapabilityActivations() {
		if activation != nil {
			s.Activations[CapabilityID(activation.GetId())] = activation.GetActive()
		}
	}

	return s
}

// ActiveIDs returns the active capability IDs from a committed policy in
// deterministic order. Nil activations and inactive entries are ignored so
// callers can pass the result directly to membership admission gates.
func ActiveIDs(policy *commonpb.ClusterPolicy) []uint32 {
	if policy == nil {
		return nil
	}

	active := make([]uint32, 0, len(policy.GetCapabilityActivations()))
	for _, activation := range policy.GetCapabilityActivations() {
		if activation != nil && activation.GetActive() {
			active = append(active, activation.GetId())
		}
	}
	slices.Sort(active)

	return active
}

// Active returns the typed active capability IDs from a committed policy in
// ascending order.
func Active(policy *commonpb.ClusterPolicy) []CapabilityID {
	ids := ActiveIDs(policy)
	active := make([]CapabilityID, len(ids))
	for i, id := range ids {
		active[i] = CapabilityID(id)
	}

	return active
}

// ValidateSupportedActive refuses active capabilities this binary
// cannot enforce. It is used at boot and after installing a leader checkpoint.
func ValidateSupportedActive(policy *commonpb.ClusterPolicy, supported []CapabilityID) error {
	for _, id := range ActiveIDs(policy) {
		if !slices.Contains(supported, CapabilityID(id)) {
			return fmt.Errorf("active capability %d is not supported by this binary", id)
		}
	}

	return nil
}

// IDsAsUint32 converts the typed capability identifiers to their protobuf wire
// representation at an API boundary.
func IDsAsUint32(ids []CapabilityID) []uint32 {
	result := make([]uint32, len(ids))
	for i, id := range ids {
		result[i] = uint32(id)
	}

	return result
}

func Normalize(ids []CapabilityID) ([]CapabilityID, error) {
	result := slices.Clone(ids)
	slices.Sort(result)
	for i := 1; i < len(result); i++ {
		if result[i] == result[i-1] {
			return nil, fmt.Errorf("%w: duplicate id %d", ErrInvalidDeclaration, result[i])
		}
	}

	return result, nil
}

// Ready returns the capabilities implemented by this binary and acknowledged
// by every current cluster member. Membership evidence is the acknowledgement
// recorded by JoinAsLearner/RefreshMembership; an empty member set is never
// considered ready.
func Ready(supported []CapabilityID, members []Member) ([]CapabilityID, error) {
	if len(members) == 0 {
		return nil, nil
	}
	supported, err := Normalize(supported)
	if err != nil {
		return nil, err
	}
	if err := ValidateMembers(members); err != nil {
		return nil, err
	}
	ready := make([]CapabilityID, 0, len(supported))
	for _, id := range supported {
		acknowledged := true
		for _, member := range members {
			if !slices.Contains(member.Capabilities, id) {
				acknowledged = false

				break
			}
		}
		if acknowledged {
			ready = append(ready, id)
		}
	}

	return ready, nil
}

// ValidateActive verifies that every active capability is acknowledged by
// every current member and is implemented by this binary.
func ValidateActive(supported, active []CapabilityID, members []Member) error {
	if len(active) == 0 {
		return nil
	}

	ready, err := Ready(supported, members)
	if err != nil {
		return fmt.Errorf("validating capability activation evidence: %w", err)
	}
	for _, required := range active {
		if !slices.Contains(ready, required) {
			return fmt.Errorf("%w: capability %d is not acknowledged by every current member", ErrCapabilityUnsupported, required)
		}
	}

	return nil
}

// Evaluate is pure. Reachability is reported separately from support: a
// temporarily unreachable voter is still a blocker for activation, while a
// learner is included because it must replay every committed entry.
func Evaluate(state State, required []CapabilityID, _ bool, members []Member) Decision {
	if err := state.Validate(); err != nil {
		return Decision{Reason: err.Error()}
	}
	required, err := Normalize(required)
	if err != nil {
		return Decision{Reason: err.Error()}
	}
	blockers := make([]Blocker, 0)
	// A required capability is not admitted merely because members advertise
	// support: the replicated activation must also have been committed.
	for _, id := range required {
		if !state.Activations[id] {
			blockers = append(blockers, Blocker{Reason: fmt.Sprintf("capability %d is inactive", id)})
		}
	}
	for _, member := range members {
		for _, id := range required {
			if !slices.Contains(member.Capabilities, id) {
				blockers = append(blockers, Blocker{NodeID: member.NodeID, Role: member.Role, Reason: fmt.Sprintf("missing capability %d", id)})

				continue
			}
			if !member.Reachable {
				blockers = append(blockers, Blocker{NodeID: member.NodeID, Role: member.Role, Reason: "member is unreachable"})
			}
		}
	}
	if len(blockers) > 0 {
		return Decision{Reason: ErrCapabilityUnsupported.Error(), Blockers: blockers}
	}

	return Decision{Allowed: true, Blockers: blockers}
}
