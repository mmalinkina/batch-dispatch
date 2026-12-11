package main

import (
	"context"
	"fmt"
	"time"
)

type product struct{ sku string }

type partner interface {
	limits(context.Context) (int, time.Duration, error)
	process(context.Context, []product) error
}

type client struct {
	service partner
	quota   rollingWindow
	gate    chan struct{}
	now     func() time.Time
	wait    func(context.Context, time.Duration) error
}

type progress struct {
	batchSize int
	waiting   time.Duration
}

func newClient(ctx context.Context, service partner) (*client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	limit, period, err := service.limits(ctx)
	if err != nil {
		return nil, fmt.Errorf("read partner limits: %w", err)
	}
	if limit <= 0 || period <= 0 {
		return nil, fmt.Errorf("partner returned invalid limits: %d products per %s", limit, period)
	}
	return &client{
		service: service,
		quota:   rollingWindow{limit: limit, period: period},
		gate:    make(chan struct{}, 1),
		now:     time.Now,
		wait:    wait,
	}, nil
}

func (c *client) upload(ctx context.Context, batches [][]product, report func(progress)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for index, batch := range batches {
		if len(batch) == 0 || len(batch) > c.quota.limit {
			return fmt.Errorf("batch %d has %d products; expected between 1 and %d", index+1, len(batch), c.quota.limit)
		}
	}

	for index, batch := range batches {
		for {
			delay, err := c.trySend(ctx, batch)
			if err != nil {
				return fmt.Errorf("send batch %d: %w", index+1, err)
			}
			if delay <= 0 {
				break
			}
			if report != nil {
				report(progress{batchSize: len(batch), waiting: delay})
			}
			if err := c.wait(ctx, delay); err != nil {
				return err
			}
		}

		if report != nil {
			report(progress{batchSize: len(batch)})
		}
	}
	return nil
}

func (c *client) trySend(ctx context.Context, batch []product) (time.Duration, error) {
	select {
	case c.gate <- struct{}{}:
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	defer func() { <-c.gate }()

	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if delay := c.quota.delay(c.now(), len(batch)); delay > 0 {
		return delay, nil
	}

	err := c.service.process(ctx, batch)
	c.quota.record(c.now(), len(batch))
	return 0, err
}

type shipment struct {
	at   time.Time
	size int
}

type rollingWindow struct {
	limit     int
	period    time.Duration
	used      int
	shipments []shipment
}

func (w *rollingWindow) delay(now time.Time, size int) time.Duration {
	cutoff := now.Add(-w.period)
	for len(w.shipments) > 0 && !w.shipments[0].at.After(cutoff) {
		w.used -= w.shipments[0].size
		w.shipments = w.shipments[1:]
	}
	needed := size - (w.limit - w.used)
	if needed <= 0 {
		return 0
	}
	for _, entry := range w.shipments {
		needed -= entry.size
		if needed <= 0 {
			return entry.at.Add(w.period).Sub(now)
		}
	}
	return w.period
}

func (w *rollingWindow) record(at time.Time, size int) {
	w.shipments = append(w.shipments, shipment{at, size})
	w.used += size
}

func wait(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
