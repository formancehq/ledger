package processing

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// AccountCandidate is the result of reading one ordered account attribute slot.
// Staged attributes already belong to the order's working state.
type AccountCandidate[R any] struct {
	Payload R
	Birth   *uint64
	Found   bool
	Deleted bool
	Staged  bool
}

// accountAttributeView supplies covered raw reads to the processors. The
// processor decides which birth, if any, can supply a domain payload.
type accountAttributeView interface {
	Scope
	AccountIncarnation(domain.AccountKey) (commonpb.AccountIncarnationReader, error)
	VolumeCandidate(domain.VolumeKey, bool) (AccountCandidate[raftcmdpb.VolumePairReader], error)
	AccountMetadataCandidate(domain.MetadataKey, bool) (AccountCandidate[commonpb.MetadataValueReader], error)
}

type accountReadAccessor[K AccessorKey, V, R any] struct {
	Accessor[K, V, R]

	read  func(K, bool) (AccountCandidate[R], error)
	owner func(K) (commonpb.AccountIncarnationReader, error)
}

func (a *accountReadAccessor[K, V, R]) Get(key K) (R, error) {
	return readAccountAttribute(key, a.read, a.owner)
}

func readAccountAttribute[K, R any](
	key K,
	read func(K, bool) (AccountCandidate[R], error),
	owner func(K) (commonpb.AccountIncarnationReader, error),
) (value R, err error) {
	first, err := read(key, false)
	if err != nil {
		return value, err
	}
	if !first.Found || first.Staged && first.Deleted {
		return value, domain.ErrNotFound
	}
	if first.Staged {
		return first.Payload, nil
	}
	var fallback AccountCandidate[R]
	var fallbackErr error
	if first.Deleted {
		fallback, fallbackErr = read(key, true)
		if fallbackErr != nil && !fallback.Found {
			return value, fallbackErr
		}
		if !fallback.Found || fallback.Deleted {
			return value, domain.ErrNotFound
		}
	}

	incarnation, err := owner(key)
	if err != nil {
		return value, err
	}
	birth := incarnation.GetBirthSequence()
	if EqualAccountBirth(first.Birth, &birth) {
		if first.Deleted {
			return value, domain.ErrNotFound
		}

		return first.Payload, nil
	}
	if !first.Deleted {
		fallback, fallbackErr = read(key, true)
	}
	if fallbackErr != nil {
		return value, fallbackErr
	}
	if !fallback.Found || fallback.Deleted || !EqualAccountBirth(fallback.Birth, &birth) {
		return value, domain.ErrNotFound
	}

	return fallback.Payload, nil
}

// EqualAccountBirth distinguishes an unbound value from birth sequence zero.
func EqualAccountBirth(left, right *uint64) bool {
	if left == nil || right == nil {
		return left == right
	}

	return *left == *right
}

type accountReadingScope struct {
	Scope

	volumes  accountReadAccessor[domain.VolumeKey, *raftcmdpb.VolumePair, raftcmdpb.VolumePairReader]
	metadata accountReadAccessor[domain.MetadataKey, *commonpb.MetadataValue, commonpb.MetadataValueReader]
}

func (s *accountReadingScope) Volumes() Accessor[domain.VolumeKey, *raftcmdpb.VolumePair, raftcmdpb.VolumePairReader] {
	return &s.volumes
}

func (s *accountReadingScope) AccountMetadata() Accessor[domain.MetadataKey, *commonpb.MetadataValue, commonpb.MetadataValueReader] {
	return &s.metadata
}

func withAccountReads(scope Scope) Scope {
	raw, ok := scope.(accountAttributeView)
	if !ok {
		return scope
	}

	return &accountReadingScope{
		Scope: scope,
		volumes: accountReadAccessor[domain.VolumeKey, *raftcmdpb.VolumePair, raftcmdpb.VolumePairReader]{
			Accessor: scope.Volumes(),
			read:     raw.VolumeCandidate,
			owner: func(key domain.VolumeKey) (commonpb.AccountIncarnationReader, error) {
				return raw.AccountIncarnation(key.AccountKey)
			},
		},
		metadata: accountReadAccessor[domain.MetadataKey, *commonpb.MetadataValue, commonpb.MetadataValueReader]{
			Accessor: scope.AccountMetadata(),
			read:     raw.AccountMetadataCandidate,
			owner: func(key domain.MetadataKey) (commonpb.AccountIncarnationReader, error) {
				return raw.AccountIncarnation(key.AccountKey)
			},
		},
	}
}
