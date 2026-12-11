package attributes

type Key interface {
	comparable
	AppendBytes(dst []byte) []byte
}

type IDWithTag struct {
	ID  U128
	Tag uint64
}

// KeyIdentity computes the canonical ID and collision tag together.
func KeyIdentity(canonical []byte) IDWithTag {
	id, tag := MakeKey(canonical)

	return IDWithTag{ID: id, Tag: tag}
}
