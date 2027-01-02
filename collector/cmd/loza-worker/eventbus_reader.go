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
		var subErr error
		if explicitSub, ok := r.bus.(eventbus.ExplicitAckSubscriber); ok {
			handler := func(hCtx context.Context, msg eventbus.Message) error {
				env := msg.Envelope()
				var settleOnce sync.Once
				rec := queueRecord{
					value:  append([]byte(nil), env.Body...),
					busMsg: msg,
					commit: func(cCtx context.Context) error {
						var err error
						settleOnce.Do(func() {
							err = msg.Ack(cCtx)
						})
						return err
					},
					nack: func(cCtx context.Context, cause error) error {
						var err error
						settleOnce.Do(func() {
							err = msg.Nack(cCtx, cause)
						})
						return err
					},
					settleBatch: func(error) {
						settleOnce.Do(func() {})
					},
				}
				select {
				case r.ch <- rec:
					return nil
				case <-hCtx.Done():
					return hCtx.Err()
				case <-subCtx.Done():
					return subCtx.Err()
				}
			}
			subErr = explicitSub.SubscribeExplicitAck(subCtx, r.topic, r.group, handler)
		} else {
			handler := func(hCtx context.Context, msg eventbus.Message) error {
				env := msg.Envelope()
				settled := make(chan error, 1)
				var settleOnce sync.Once
				rec := queueRecord{
					value:  append([]byte(nil), env.Body...),
					busMsg: msg,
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
					settleBatch: func(err error) {
						settleOnce.Do(func() {
							settled <- err
						})
					},
				}
				// Legacy adapters without ExplicitAckSubscriber may acknowledge when
				// the handler returns nil, so keep it open until settled.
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
			subErr = r.bus.Subscribe(subCtx, r.topic, r.group, handler)
		}

		if subErr != nil {
			r.mu.Lock()
			closed := r.closed
			r.cancel = nil
			r.mu.Unlock()
			cancel()
			if closed {
				return nil, fmt.Errorf("reader closed")
			}
			return nil, fmt.Errorf("eventbus subscribe: %w", subErr)
		}

		r.mu.Lock()
		closed := r.closed
		r.mu.Unlock()
		if closed {
			cancel()
			return nil, fmt.Errorf("reader closed")
		}
	}

	// Collect records with a stopped timer to avoid timer leaks on early returns.
	var records []queueRecord
	timer := time.NewTimer(timeout)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()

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
	case <-timer.C:
		return nil, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (r *eventbusQueueReader) CommitBatch(ctx context.Context, records []queueRecord) error {
	if len(records) == 0 {
		return nil
	}
	if batchAcker, ok := r.bus.(eventbus.BatchAcker); ok {
		msgs := make([]eventbus.Message, 0, len(records))
		for _, rec := range records {
			if rec.busMsg != nil {
				msgs = append(msgs, rec.busMsg)
			}
		}
		err := batchAcker.AckBatch(ctx, msgs)
		for _, rec := range records {
			if rec.settleBatch != nil {
				rec.settleBatch(err)
			}
		}
		return err
	}

	var firstErr error
	for _, rec := range records {
		if rec.commit == nil {
			continue
		}
		if err := rec.commit(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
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
