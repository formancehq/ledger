package commonpb

// TechnicalConfig adapts the flat policy fields to the released technical
// update and persisted cluster-state formats. It is never a second authority.
func (p *ClusterPolicy) TechnicalConfig() *ClusterConfig {
	if p == nil || !p.GetTechnicalConfigPresent() {
		return nil
	}

	return (&ClusterConfig{
		RotationThreshold:      p.GetRotationThreshold(),
		BloomVolumes:           p.GetBloomVolumes(),
		BloomMetadata:          p.GetBloomMetadata(),
		BloomReferences:        p.GetBloomReferences(),
		BloomLedgers:           p.GetBloomLedgers(),
		BloomBoundaries:        p.GetBloomBoundaries(),
		BloomTransactions:      p.GetBloomTransactions(),
		BloomSinkConfigs:       p.GetBloomSinkConfigs(),
		BloomNumscriptVersions: p.GetBloomNumscriptVersions(),
		BloomNumscriptContents: p.GetBloomNumscriptContents(),
		HashAlgorithm:          p.GetHashAlgorithm(),
		BloomLedgerMetadata:    p.GetBloomLedgerMetadata(),
		BloomPreparedQueries:   p.GetBloomPreparedQueries(),
		BloomIndexes:           p.GetBloomIndexes(),
	}).CloneVT()
}

// SetTechnicalConfig imports a released config into the flat policy fields.
func (p *ClusterPolicy) SetTechnicalConfig(cfg *ClusterConfig) {
	if cfg == nil {
		p.TechnicalConfigPresent = false
		p.RotationThreshold = 0
		p.BloomVolumes = nil
		p.BloomMetadata = nil
		p.BloomReferences = nil
		p.BloomLedgers = nil
		p.BloomBoundaries = nil
		p.BloomTransactions = nil
		p.BloomSinkConfigs = nil
		p.BloomNumscriptVersions = nil
		p.BloomNumscriptContents = nil
		p.HashAlgorithm = 0
		p.BloomLedgerMetadata = nil
		p.BloomPreparedQueries = nil
		p.BloomIndexes = nil

		return
	}
	cloned := cfg.CloneVT()
	p.TechnicalConfigPresent = true
	p.RotationThreshold = cloned.GetRotationThreshold()
	p.BloomVolumes = cloned.GetBloomVolumes()
	p.BloomMetadata = cloned.GetBloomMetadata()
	p.BloomReferences = cloned.GetBloomReferences()
	p.BloomLedgers = cloned.GetBloomLedgers()
	p.BloomBoundaries = cloned.GetBloomBoundaries()
	p.BloomTransactions = cloned.GetBloomTransactions()
	p.BloomSinkConfigs = cloned.GetBloomSinkConfigs()
	p.BloomNumscriptVersions = cloned.GetBloomNumscriptVersions()
	p.BloomNumscriptContents = cloned.GetBloomNumscriptContents()
	p.HashAlgorithm = cloned.GetHashAlgorithm()
	p.BloomLedgerMetadata = cloned.GetBloomLedgerMetadata()
	p.BloomPreparedQueries = cloned.GetBloomPreparedQueries()
	p.BloomIndexes = cloned.GetBloomIndexes()
}
