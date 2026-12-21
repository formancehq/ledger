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
	AccountIncarnation(domain.AccountKey) (commonpb.AccountIncarnationReader, error)
	VolumeCandidate(domain.VolumeKey, bool) (AccountCandidate[raftcmdpb.VolumePairReader], error)
	AccountMetadataCandidate(domain.MetadataKey, bool) (AccountCandidate[commonpb.MetadataValueReader], error)
}

// readCurrentVolume is called by the posting and Numscript processors.
// Orders with skip handling see their buffered writes before covered candidates.
func readCurrentVolume(scope Scope, key domain.VolumeKey) (raftcmdpb.VolumePairReader, error) {
	view, overlay := accountReadSource(scope)
	if view == nil {
		return scope.Volumes().Get(key)
	}
	if overlay != nil {
		if value, staged, err := overlay.volumes.getStaged(key); staged {
			return value, err
		}
	}

	return readAccountAttribute(key, view.VolumeCandidate, func(key domain.VolumeKey) (commonpb.AccountIncarnationReader, error) {
		return view.AccountIncarnation(key.AccountKey)
	})
}

func readCurrentAccountMetadata(scope Scope, key domain.MetadataKey) (commonpb.MetadataValueReader, error) {
	view, overlay := accountReadSource(scope)
	if view == nil {
		return scope.AccountMetadata().Get(key)
	}
	if overlay != nil {
		if value, staged, err := overlay.accountMetadata.getStaged(key); staged {
			return value, err
		}
	}

	return readAccountAttribute(key, view.AccountMetadataCandidate, func(key domain.MetadataKey) (commonpb.AccountIncarnationReader, error) {
		return view.AccountIncarnation(key.AccountKey)
	})
}

func accountReadSource(scope Scope) (accountAttributeView, *orderOverlayScope) {
	if safe, ok := scope.(*skipSafeScope); ok {
		scope = safe.inner
	}
	overlay, ok := scope.(*orderOverlayScope)
	if ok {
		scope = overlay.Scope
	}
	view, _ := scope.(accountAttributeView)

	return view, overlay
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
