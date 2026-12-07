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
	now  func() time.Time
	wait func(context.Context, time.Duration) error
}

type progress struct {
	sent      int
	batchSize int
	waiting   time.Duration
}

func (c client) upload(ctx context.Context, service partner, batches [][]product, report func(progress)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	limit, period, err := service.limits(ctx)
	if err != nil {
		return fmt.Errorf("read partner limits: %w", err)
	}
	if limit <= 0 || period <= 0 {
		return fmt.Errorf("partner returned invalid limits: %d products per %s", limit, period)
	}
	for index, batch := range batches {
		if len(batch) == 0 || len(batch) > limit {
			return fmt.Errorf("batch %d has %d products; expected between 1 and %d", index+1, len(batch), limit)
		}
	}

	quota := rollingWindow{limit: limit, period: period}
	sent := 0
	for index, batch := range batches {
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			delay := quota.delay(c.now(), len(batch))
			if delay <= 0 {
				break
			}
			if report != nil {
				report(progress{sent: sent, batchSize: len(batch), waiting: delay})
			}
			if err := c.wait(ctx, delay); err != nil {
				return err
			}
		}

		if err := service.process(ctx, batch); err != nil {
			return fmt.Errorf("send batch %d: %w", index+1, err)
		}
		quota.record(c.now(), len(batch))
		sent += len(batch)
		if report != nil {
			report(progress{sent: sent, batchSize: len(batch)})
		}
	}
	return nil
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
