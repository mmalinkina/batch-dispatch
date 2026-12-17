package main

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestUploadCountsProductsAndWaitsForEnoughCapacity(t *testing.T) {
	start := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	now := start
	period := time.Minute
	service := &testPartner{limit: 100, period: period, now: func() time.Time { return now }}
	dispatcher := newTestClient(t, service)
	dispatcher.now = func() time.Time { return now }
	dispatcher.wait = func(_ context.Context, duration time.Duration) error {
		now = now.Add(duration)
		return nil
	}
	batches := [][]product{
		make([]product, 60), make([]product, 40), make([]product, 70), make([]product, 30), make([]product, 50),
	}
	if err := dispatcher.upload(context.Background(), batches, nil); err != nil {
		t.Fatal(err)
	}
	want := []arrival{
		{start, 60}, {start, 40}, {start.Add(period), 70}, {start.Add(period), 30}, {start.Add(2 * period), 50},
	}
	if !reflect.DeepEqual(service.calls, want) {
		t.Fatalf("sent %#v, want %#v", service.calls, want)
	}
}

func TestConcurrentUploadsSharePartnerQuota(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var elapsed atomic.Int64
	now := func() time.Time { return time.Unix(0, elapsed.Load()) }
	service := &testPartner{limit: 100, period: time.Minute, now: now}
	dispatcher := newTestClient(t, service)
	dispatcher.now = now
	dispatcher.wait = func(_ context.Context, delay time.Duration) error {
		elapsed.Add(int64(delay))
		return nil
	}

	start := make(chan struct{})
	results := make(chan error, 2)
	for range 2 {
		go func() {
			<-start
			results <- dispatcher.upload(ctx, [][]product{make([]product, 60)}, nil)
		}()
	}
	close(start)
	for range 2 {
		select {
		case err := <-results:
			if err != nil {
				t.Error(err)
			}
		case <-ctx.Done():
			t.Fatal("senders did not finish")
		}
	}
	if len(service.calls) != 2 || service.calls[1].at.Sub(service.calls[0].at) < service.period {
		t.Fatalf("want two batches separated by the quota window, got %+v", service.calls)
	}
}

func TestUploadRejectsOversizedBatchBeforeSending(t *testing.T) {
	service := &testPartner{limit: 100, period: time.Minute, now: time.Now}
	dispatcher := newTestClient(t, service)
	batches := [][]product{make([]product, 40), make([]product, 101)}

	err := dispatcher.upload(context.Background(), batches, nil)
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
	dispatcher := newTestClient(t, service)
	dispatcher.now = func() time.Time { return now }
	dispatcher.wait = func(ctx context.Context, _ time.Duration) error {
		cancel()
		return ctx.Err()
	}
	err := dispatcher.upload(ctx, [][]product{make([]product, 10), make([]product, 1)}, nil)
	if !errors.Is(err, context.Canceled) || len(service.calls) != 1 {
		t.Fatalf("cancel returned %v with %d calls", err, len(service.calls))
	}
}

func newTestClient(t *testing.T, service partner) *client {
	t.Helper()
	dispatcher, err := newClient(context.Background(), service)
	if err != nil {
		t.Fatal(err)
	}
	return dispatcher
}

type arrival struct {
	at    time.Time
	count int
}

type testPartner struct {
	mu           sync.Mutex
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
	s.mu.Lock()
	defer s.mu.Unlock()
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

func TestUploadValidatesEveryBatchBeforeSending(t *testing.T) {
	service := &testPartner{limit: 10, period: time.Minute, now: time.Now}
	dispatcher := newTestClient(t, service)

	err := dispatcher.upload(context.Background(), [][]product{{{sku: "SKU-1"}}, nil}, nil)
	if err == nil {
		t.Fatal("accepted an empty second batch")
	}
	if service.processCalls != 0 {
		t.Fatalf("sent %d batches before rejecting the upload", service.processCalls)
	}
}

func TestNewClientRejectsInvalidPartnerLimits(t *testing.T) {
	for _, service := range []*testPartner{
		{limit: 0, period: time.Minute},
		{limit: 10, period: 0},
	} {
		if dispatcher, err := newClient(context.Background(), service); err == nil || dispatcher != nil {
			t.Fatalf("newClient accepted %d products per %s", service.limit, service.period)
		}
	}
}

type failedReplyPartner struct {
	*testPartner
	err error
}

func (s failedReplyPartner) process(context.Context, []product) error {
	return s.err
}

func TestFailedPartnerReplyStillConsumesQuota(t *testing.T) {
	now := time.Unix(0, 0)
	replyError := errors.New("partner reply lost")
	service := failedReplyPartner{&testPartner{limit: 1, period: time.Minute}, replyError}
	dispatcher := newTestClient(t, service)
	dispatcher.now = func() time.Time { return now }
	batch := []product{{sku: "SKU-1"}}

	if _, err := dispatcher.trySend(context.Background(), batch); !errors.Is(err, replyError) {
		t.Fatalf("first trySend returned %v, want partner error", err)
	}
	if delay, err := dispatcher.trySend(context.Background(), batch); err != nil || delay != time.Minute {
		t.Fatalf("next trySend = %v, %v; want one-minute delay", delay, err)
	}
}

func TestCanceledUploadDoesNotSendAvailableBatch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	service := &testPartner{limit: 10, period: time.Minute, now: time.Now}
	dispatcher := newTestClient(t, service)

	err := dispatcher.upload(ctx, [][]product{{{sku: "SKU-1"}}}, nil)
	if !errors.Is(err, context.Canceled) || service.processCalls != 0 {
		t.Fatalf("canceled upload returned %v with %d partner calls", err, service.processCalls)
	}
}
