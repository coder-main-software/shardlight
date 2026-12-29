package index

import "math/bits"

// Bitmap tracks deleted documents. It is read-only once published; Clone before writing.
type Bitmap []uint64

func NewBitmap(n int) Bitmap { return make(Bitmap, (n+63)/64) }

func (b Bitmap) Has(i uint32) bool {
	w := int(i / 64)
	return w < len(b) && b[w]&(1<<(i%64)) != 0
}

func (b Bitmap) Set(i uint32)  { b[i/64] |= 1 << (i % 64) }
func (b Bitmap) Clone() Bitmap { return append(Bitmap(nil), b...) }

func (b Bitmap) Count() int {
	n := 0
	for _, w := range b {
		n += bits.OnesCount64(w)
	}
	return n
}
