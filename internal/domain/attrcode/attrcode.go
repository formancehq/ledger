// Package attrcode defines the persisted identities shared by attributes,
// coverage declarations, and preparation fingerprints.
package attrcode

// Keep these byte values stable across supported storage epochs.
const (
	Volume             byte = 0x01
	Metadata           byte = 0x02
	Transaction        byte = 0x03
	Ledger             byte = 0x04
	Boundary           byte = 0x05
	Reference          byte = 0x06
	LedgerMetadata     byte = 0x07
	SinkConfig         byte = 0x08
	NumscriptVersion   byte = 0x09
	NumscriptContent   byte = 0x0A
	PreparedQuery      byte = 0x0B
	Index              byte = 0x0C
	AccountIncarnation byte = 0x0D
)
