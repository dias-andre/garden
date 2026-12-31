package lib

// Fifo is a queue backed by a slice. It is not safe for concurrent use.
type Fifo[T any] struct {
	items        []T
	minShrinkCap int
}

func NewFifo[T any]() *Fifo[T] {
	var newFifo Fifo[T]
	newFifo.minShrinkCap = 100
	return &newFifo
}

func (f *Fifo[T]) WithMinShrinkCap(s int) *Fifo[T] {
	f.minShrinkCap = s
	return f
}

func (f *Fifo[T]) Push(item T) {
	f.items = append(f.items, item)
}

func (f *Fifo[T]) Pop() (T, bool) {
	var zero T
	if len(f.items) == 0 {
		return zero, false
	}

	item := f.items[0]
	f.items[0] = zero
	f.items = f.items[1:]
	if cap(f.items) > f.minShrinkCap && len(f.items) <= cap(f.items)/4 {
		newItems := make([]T, len(f.items), len(f.items)*2)
		copy(newItems, f.items)
		f.items = newItems
	}
	return item, true
}

func (f *Fifo[T]) Size() int {
	return len(f.items)
}
