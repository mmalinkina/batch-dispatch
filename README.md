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

## How the client decides when to send

The client keeps the size and time of each recent batch. When a batch falls outside the window, its size stops counting toward the limit. If the next batch does not fit, the client waits until enough capacity is free for that whole batch. A batch that is larger than the partner's limit is rejected before the upload starts.

The first version uses one sender and keeps the original batch order. It counts a batch in its own window from the time the partner call returns. This is conservative if the partner takes time to reply. The demo partner runs in the same process, and the program stops on the first send error. Limits are tracked for one upload.

## Run the tests

```sh
go test -race -v ./...
```

The tests use a controlled clock to check product counts, the exact window boundary, and cancellation without waiting for a real minute.
