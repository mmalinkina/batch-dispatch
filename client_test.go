package main

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestUploadCountsProductsAndWaitsForEnoughCapacity(t *testing.T) {
	start := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	now := start
	period := time.Minute
	service := &testPartner{limit: 100, period: period, now: func() time.Time { return now }}
	client := client{
		now: func() time.Time { return now },
		wait: func(_ context.Context, duration time.Duration) error {
			now = now.Add(duration)
			return nil
		},
	}
	batches := [][]product{
		make([]product, 60), make([]product, 40), make([]product, 70), make([]product, 30), make([]product, 50),
	}
	if err := client.upload(context.Background(), service, batches, nil); err != nil {
		t.Fatal(err)
	}
	want := []arrival{
		{start, 60}, {start, 40}, {start.Add(period), 70}, {start.Add(period), 30}, {start.Add(2 * period), 50},
	}
	if !reflect.DeepEqual(service.calls, want) {
		t.Fatalf("sent %#v, want %#v", service.calls, want)
	}
}

func TestUploadRejectsOversizedBatchBeforeSending(t *testing.T) {
	service := &testPartner{limit: 100, period: time.Minute, now: time.Now}
	dispatcher := client{now: time.Now, wait: wait}
	batches := [][]product{make([]product, 40), make([]product, 101)}

	err := dispatcher.upload(context.Background(), service, batches, nil)
	if err == nil || err.Error() != "batch 2 has 101 products; expected between 1 and 100" {
		t.Fatalf("expected a batch size error, got %v", err)
	}
	if service.processCalls != 0 {
		t.Fatalf("partner received %d calls before validation finished; want 0", service.processCalls)
	}
}

func TestWindowWaitsPastOldestRecordIfItDoesNotFreeEnough(t *testing.T) {
	start := time.Unix(0, 0)
	quota := rollingWindow{limit: 100, period: time.Minute}
	quota.record(start, 30)
	quota.record(start.Add(10*time.Second), 70)
	if got := quota.delay(start.Add(20*time.Second), 50); got != 50*time.Second {
		t.Fatalf("delay = %s, want 50s", got)
	}
	if got := quota.delay(start.Add(70*time.Second), 50); got != 0 {
		t.Fatalf("delay at boundary = %s, want 0", got)
	}
}

func TestUploadStopsWhileWaiting(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	now := time.Unix(0, 0)
	service := &testPartner{limit: 10, period: time.Minute, now: func() time.Time { return now }}
	client := client{
		now: func() time.Time { return now },
		wait: func(ctx context.Context, _ time.Duration) error {
			cancel()
			return ctx.Err()
		},
	}
	err := client.upload(ctx, service, [][]product{make([]product, 10), make([]product, 1)}, nil)
	if !errors.Is(err, context.Canceled) || len(service.calls) != 1 {
		t.Fatalf("cancel returned %v with %d calls", err, len(service.calls))
	}
}

type arrival struct {
	at    time.Time
	count int
}

type testPartner struct {
	limit        int
	period       time.Duration
	now          func() time.Time
	calls        []arrival
	processCalls int
}

func (s *testPartner) limits(context.Context) (int, time.Duration, error) {
	return s.limit, s.period, nil
}

func (s *testPartner) process(_ context.Context, batch []product) error {
	s.processCalls++
	now := s.now()
	count := len(batch)
	for _, previous := range s.calls {
		if now.Sub(previous.at) < s.period {
			count += previous.count
		}
	}
	if count > s.limit {
		return errors.New("partner rejected the upload: product limit exceeded")
	}
	s.calls = append(s.calls, arrival{now, len(batch)})
	return nil
}
