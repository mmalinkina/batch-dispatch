# Batch Dispatch

A shop needs to upload 250 products to a partner that accepts at most 100 products in any rolling time window. A batch of 60 products uses 60 places in that window. Batch Dispatch sends what fits and waits before sending the next batch.

This Go project is inspired by the [KazanExpress client exercise](https://github.com/Hexlet/ru-test-assignments/blob/main/go/kazanexpress/golang-test-task.md).

## Run the demo

You need Go 1.23 or later. In this directory, run:

```sh
go run .
```

The demo uses a two-second window so you can watch the whole upload in about four seconds. The client sends 60 and 40 products, waits, sends 70 and 30, then waits again before sending the last 50. The sample partner checks the limit independently and rejects a batch if it would exceed the limit.

Set a longer window with `go run . -window=1m`. Press **Ctrl+C** while the client is waiting to cancel the remaining batches.

## Try two senders

```sh
go run . -parallel
```

Both senders use the same partner and share its 100-product limit. The terminal shows which sender is waiting and which batch was sent. One sender can use the remaining quota while the other waits for a larger batch. Each sender keeps its own batch order.

## How the client decides when to send

The client keeps the size and time of each recent batch. When a batch falls outside the window, its size stops counting toward the limit. If the next batch does not fit, the client waits until enough capacity is free for that whole batch. A batch that is larger than the partner's limit is rejected before the upload starts.

One client owns the quota for one partner. Concurrent uploads share that client. It checks the quota and calls the partner one batch at a time. While an upload waits for capacity, other uploads can check whether their own batches fit.

The client records each attempted batch after the partner call returns. This makes the client conservative when a reply is slow or an error leaves delivery uncertain. The quota lives in one process. The demo partner runs in that process too.

For example, if the partner accepts a batch of 60 products and its reply is
lost, the next upload has room for 40 products until the 60-product attempt
expires. The caller receives the original error and decides how to reconcile
the batch with the partner.

## Run the tests

```sh
go test -race -v ./...
```

The tests use a controlled clock to check product counts, the exact window boundary, competing uploads, and cancellation without waiting for a real minute.
