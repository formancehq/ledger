package scratch

const (
	pageSize         = 4096
	defaultPageCount = 1024
)

type page struct {
	// Zero means the slot is empty; otherwise this is one plus the
	// physical page number.
	tag  int64
	data *[pageSize]byte
}

// readPages caches small random reads without mapping the scratch file.
// Large values are read directly so they do not evict the search path.
func (t *Tree) readPages(at int64, dst []byte) error {
	if len(dst) > pageSize {
		_, err := t.file.ReadAt(dst, at)

		return err
	}
	for len(dst) > 0 {
		number, within := at/pageSize, int(at%pageSize)
		index := number % int64(len(t.pages))
		slot := &t.pages[index]
		if slot.data == nil {
			slot.data = new([pageSize]byte)
		}
		if slot.tag != number+1 {
			base := number * pageSize
			size := min(pageSize, t.end-base)
			// Byte zero is reserved. Before the first append it does not
			// exist on disk, but no nonempty read can use it in that case.
			if _, err := t.file.ReadAt(slot.data[:size], base); err != nil {
				slot.tag = 0

				return err
			}
			slot.tag = number + 1
		}
		n := copy(dst, slot.data[within:])
		dst, at = dst[n:], at+int64(n)
	}

	return nil
}

// write sends changes to the file immediately and keeps resident pages
// coherent. The cache keeps no dirty metadata and needs no flush on close.
func (t *Tree) write(at int64, src []byte) error {
	if _, err := t.file.WriteAt(src, at); err != nil {
		return err
	}
	for len(src) > 0 {
		number, within := at/pageSize, int(at%pageSize)
		slot := &t.pages[number%int64(len(t.pages))]
		n := min(len(src), pageSize-within)
		if slot.tag == number+1 {
			copy(slot.data[within:], src[:n])
		}
		src, at = src[n:], at+int64(n)
	}

	return nil
}
