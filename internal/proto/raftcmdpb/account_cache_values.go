package raftcmdpb

// CacheBirth returns the optional birth stored with the cached payload.
func (v *VolumePairValue) CacheBirth() *uint64 {
	if v == nil {
		return nil
	}

	return v.BirthSequence
}

// CacheBirth returns the optional birth stored with the cached payload.
func (v *AccountMetadataValue) CacheBirth() *uint64 {
	if v == nil {
		return nil
	}

	return v.BirthSequence
}
