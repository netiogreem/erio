package internal

import (
	"sync/atomic"

	"golang.org/x/sys/cpu"
)

type Holder[T any] struct {
	_     cpu.CacheLinePad
	value atomic.Pointer[T]
	_     cpu.CacheLinePad
}

func (this *Holder[T]) Snapshot() *T {
	return this.value.Load()
}

func (this *Holder[T]) Load() *T {
	return this.value.Load()
}

func (this *Holder[T]) Publish(value *T) {
	this.value.Store(value)
}

func (this *Holder[T]) Store(value *T) {
	this.value.Store(value)
}

func (this *Holder[T]) Clear() {
	this.value.Store(nil)
}
