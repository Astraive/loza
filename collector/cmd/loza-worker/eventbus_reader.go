package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/astraive/loza/collector/internal/eventbus"
)

// eventbusQueueReader implements queueReader using the eventbus abstraction.
type eventbusQueueReader struct {
	bus    eventbus.Bus
	topic  string
	group  string
	ch     chan queueRecord
	mu     sync.Mutex
	closed bool
	cancel context.CancelFunc
}

func newEventbusQueueReader(bus eventbus.Bus, topic, group string) *eventbusQueueReader {
	return &eventbusQueueReader{
		bus:   bus,
		topic: topic,
		group: group,
		ch:    make(chan queueRecord, 1000),
	}
}

func (r *eventbusQueueReader) Poll(ctx context.Context, timeout time.Duration) ([]queueRecord, error) {
	var (
		subCtx        context.Context
		cancel        context.CancelFunc
		needSubscribe bool
	)
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, fmt.Errorf("reader closed")
	}
	// Subscribe on first poll
	if r.cancel == nil {
		subCtx, cancel = context.WithCancel(ctx)
		r.cancel = cancel
		needSubscribe = true
	}
	r.mu.Unlock()

	if needSubscribe {
		handler := func(hCtx context.Context, msg eventbus.Message) error {
			env := msg.Envelope()
			settled := make(chan error, 1)
			var settleOnce sync.Once
			rec := queueRecord{
				value: append([]byte(nil), env.Body...),
				commit: func(cCtx context.Context) error {
					var err error
					settleOnce.Do(func() {
						err = msg.Ack(cCtx)
						settled <- err
					})
					return err
				},
				nack: func(cCtx context.Context, cause error) error {
					var err error
					settleOnce.Do(func() {
						err = msg.Nack(cCtx, cause)
						handlerErr := cause
						if handlerErr == nil {
							handlerErr = err
						}
						if handlerErr == nil {
							handlerErr = errors.New("message nacked")
						}
						settled <- handlerErr
					})
					return err
				},
			}
			// Some adapters acknowledge when the handler returns nil, so keep
			// it open until the worker settles the record via commit or nack.
			select {
			case r.ch <- rec:
				select {
				case err := <-settled:
					return err
				case <-hCtx.Done():
					return hCtx.Err()
				case <-subCtx.Done():
					return subCtx.Err()
				}
			case <-hCtx.Done():
				return hCtx.Err()
			case <-subCtx.Done():
				return subCtx.Err()
			}
		}

		if err := r.bus.Subscribe(subCtx, r.topic, r.group, handler); err != nil {
			r.mu.Lock()
			closed := r.closed
			r.cancel = nil
			r.mu.Unlock()
			cancel()
			if closed {
				return nil, fmt.Errorf("reader closed")
			}
			return nil, fmt.Errorf("eventbus subscribe: %w", err)
		}

		r.mu.Lock()
		closed := r.closed
		r.mu.Unlock()
		if closed {
			cancel()
			return nil, fmt.Errorf("reader closed")
		}
	}

	// Collect records with timeout
	var records []queueRecord
	deadline := time.After(timeout)

	select {
	case rec := <-r.ch:
		records = append(records, rec)
		// Drain any additional records that are immediately available
		for {
			select {
			case rec := <-r.ch:
				records = append(records, rec)
			default:
				return records, nil
			}
		}
	case <-deadline:
		return nil, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (r *eventbusQueueReader) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	subCancel := r.cancel
	r.cancel = nil
	r.mu.Unlock()

	closeCtx, cancel := context.WithTimeout(context.Background(), workerCommitTimeout)
	defer cancel()
	err := r.bus.Close(closeCtx)
	if subCancel != nil {
		subCancel()
	}
	return err
}
