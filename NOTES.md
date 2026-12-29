# Lab 2 — Logical Clocks

**Team** — Tair Kartabayev (solo)

## How to run my image

Start Docker Desktop and run these commands from the root of a fresh clone of the fork after GitHub Actions has published the image for the latest commit on `main`.

```sh
export IMAGE="ghcr.io/kartabayevtair/cdc-lab2:$(git rev-parse HEAD)"
docker compose pull
docker compose up -d
curl http://127.0.0.1:8001/health
```

The three nodes listen on ports 8001, 8002 and 8003. Run `docker compose down` when finished.

## Why each peer has its own queue

If A loses its connection to B, it can still send messages to C. The queue for B retries the same packet until B confirms it. If only the confirmation gets lost, B recognizes the packet ID and skips the duplicate.

Transfers and snapshot markers use the same queue. This keeps a marker from overtaking a transfer. In the snapshot test, A sent 100 to B while their connection was down. The snapshot recorded 2900 in the accounts and 100 in transit.

## Bug found during testing

An extra HTTP test sent `PUT /kv/test` with `{"value": "x", "context": null}`. Python read `null` as `None`, so `context.copy()` raised an error. The [fix](https://github.com/kartabayevtair/cdc-lab2/commit/6856f10008bace648cd0ae0e96320fdbeaab8a5e) checks the context before updating the key. The same request now returns HTTP 400 and leaves the key unchanged.

## Local test run

I ran `./test.sh` on my Mac. All 14 tests passed in 12.62 seconds, including both snapshot tests.
