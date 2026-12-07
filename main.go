package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"time"
)

func main() {
	period := flag.Duration("window", 2*time.Second, "rolling quota window for the demo")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	if err := runDemo(ctx, os.Stdout, *period); err != nil {
		if errors.Is(err, context.Canceled) {
			fmt.Fprintln(os.Stdout, "Upload canceled. No further batches were sent.")
			return
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runDemo(ctx context.Context, output io.Writer, period time.Duration) error {
	const limit = 100
	const total = 250
	if period <= 0 {
		return errors.New("window must be positive")
	}
	service := &demoPartner{limit: limit, period: period}
	dispatcher := client{now: time.Now, wait: wait}
	var batches [][]product
	sku := 1
	for _, size := range []int{60, 40, 70, 30, 50} {
		batch := make([]product, size)
		for i := range batch {
			batch[i] = product{sku: fmt.Sprintf("SKU-%03d", sku)}
			sku++
		}
		batches = append(batches, batch)
	}

	start := time.Now()
	fmt.Fprintf(output, "Importing %d products. Partner limit: %d products in any %s window.\n", total, limit, period)
	err := dispatcher.upload(ctx, service, batches, func(p progress) {
		elapsed := time.Since(start).Round(time.Millisecond)
		if p.waiting > 0 {
			fmt.Fprintf(output, "%6s  Waiting %s before sending the next %d products.\n", elapsed, p.waiting.Round(time.Millisecond), p.batchSize)
			return
		}
		fmt.Fprintf(output, "%6s  Sent %d products (%d/%d).\n", elapsed, p.batchSize, p.sent, total)
	})
	if err == nil {
		fmt.Fprintln(output, "Import complete.")
	}
	return err
}

type demoPartner struct {
	limit    int
	period   time.Duration
	accepted []shipment
}

func (s *demoPartner) limits(context.Context) (int, time.Duration, error) {
	return s.limit, s.period, nil
}

func (s *demoPartner) process(ctx context.Context, batch []product) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	now := time.Now()
	count := len(batch)
	for _, item := range s.accepted {
		if now.Sub(item.at) < s.period {
			count += item.size
		}
	}
	if count > s.limit {
		return errors.New("partner rejected the upload: product limit exceeded")
	}
	s.accepted = append(s.accepted, shipment{now, len(batch)})
	return nil
}
