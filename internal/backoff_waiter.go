package internal

import "time"

type BackoffWaiterError string

func (this BackoffWaiterError) Error() string {
	return string(this)
}

const (
	ErrBackoffWaiterInvalidInitial        BackoffWaiterError = "erio: backoff initial duration must be positive"
	ErrBackoffWaiterInvalidMaximum        BackoffWaiterError = "erio: backoff maximum duration must be positive"
	ErrBackoffWaiterInitialExceedsMaximum BackoffWaiterError = "erio: backoff initial duration exceeds maximum duration"
)

type BackoffWaiter struct {
	initialDuration time.Duration
	maximumDuration time.Duration
	currentDuration time.Duration
	interruptSignal *Signal
}

func NewBackoffWaiter(initialDuration time.Duration, maximumDuration time.Duration) (*BackoffWaiter, error) {
	if initialDuration <= 0 {
		return nil, ErrBackoffWaiterInvalidInitial
	}

	if maximumDuration <= 0 {
		return nil, ErrBackoffWaiterInvalidMaximum
	}

	if initialDuration > maximumDuration {
		return nil, ErrBackoffWaiterInitialExceedsMaximum
	}

	return &BackoffWaiter{
		initialDuration: initialDuration,
		maximumDuration: maximumDuration,
		currentDuration: 0,
		interruptSignal: NewSignal(),
	}, nil
}

func (this *BackoffWaiter) Prepare() {
	this.currentDuration = 0
	this.interruptSignal = NewSignal()
}

func (this *BackoffWaiter) Wait() (interrupted bool) {
	if this.currentDuration == 0 {
		this.currentDuration = this.initialDuration
	} else if this.currentDuration > this.maximumDuration-this.currentDuration {
		this.currentDuration = this.maximumDuration
	} else {
		this.currentDuration *= 2
	}

	return this.interruptSignal.WaitUntil(time.Now().Add(this.currentDuration))
}

func (this *BackoffWaiter) Reset() {
	this.currentDuration = 0
}

func (this *BackoffWaiter) Interrupt() {
	this.interruptSignal.Signal()
}
