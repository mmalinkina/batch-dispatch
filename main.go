package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sync"
	"time"
)

func main() {
	period := flag.Duration("window", 2*time.Second, "rolling quota window for the demo")
	parallel := flag.Bool("parallel", false, "run two uploaders through the same quota")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	if err := runDemo(ctx, os.Stdout, *period, *parallel); err != nil {
		if errors.Is(err, context.Canceled) {
			fmt.Fprintln(os.Stdout, "Upload canceled. No further batches were sent.")
			return
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runDemo(ctx context.Context, output io.Writer, period time.Duration, parallel bool) error {
	const limit = 100
	const total = 250
	if period <= 0 {
		return errors.New("window must be positive")
	}
	service := &demoPartner{limit: limit, period: period}
	dispatcher, err := newClient(ctx, service)
	if err != nil {
		return err
	}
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
	var outputMu sync.Mutex
	sent := 0
	report := func(sender string) func(progress) {
		return func(p progress) {
			outputMu.Lock()
			defer outputMu.Unlock()
			elapsed := time.Since(start).Round(time.Millisecond)
			if p.waiting > 0 {
				fmt.Fprintf(output, "%6s  %s waiting %s before sending %d products.\n", elapsed, sender, p.waiting.Round(time.Millisecond), p.batchSize)
				return
			}
			sent += p.batchSize
			fmt.Fprintf(output, "%6s  %s sent %d products (%d/%d).\n", elapsed, sender, p.batchSize, sent, total)
		}
	}
	if parallel {
		results := make(chan error, 2)
		go func() { results <- dispatcher.upload(ctx, batches[:2], report("Sender A")) }()
		go func() { results <- dispatcher.upload(ctx, batches[2:], report("Sender B")) }()
		err = errors.Join(<-results, <-results)
	} else {
		err = dispatcher.upload(ctx, batches, report("Sender"))
	}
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
