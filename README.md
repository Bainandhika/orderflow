# Orderflow

A small portfolio backend showing a Go HTTP/gRPC service, a Node.js Kafka consumer, PostgreSQL, Redis, a transactional outbox, retries and a dead letter topic. It runs as five containers: two application services and PostgreSQL, Redis and single-broker Kafka.

## Architecture

```mermaid
flowchart LR
  Browser -->|HTML UI :8080| Go[order-service: Go]
  Client -->|REST + X-API-Key| Go
  Go -->|transaction: order + outbox| PG[(PostgreSQL)]
  Go -->|cache aside| Redis[(Redis)]
  Go -->|outbox publisher| K[Kafka, KRaft]
  K -->|order.created| Node[notification-worker: Node.js]
  Node -->|GetOrder / MarkNotified| Go
  Node -->|after 3 failures| DLQ[order.created.dlq]
```

## Quickstart

```sh
docker compose up --build
```

Compose supplies local development defaults; no `.env` copy is needed. The UI is at <http://localhost:8080>. The only published application port is HTTP 8080; gRPC 50051 and all infrastructure ports stay on the Compose network. Stop with `docker compose down`. PostgreSQL data stays in the named `postgres-data` volume; use `docker compose down -v` only when you intentionally want to remove local data.

## API

Set `API_KEY` in the shell when calling the REST API, or use the local default shown below. The server checks it with a constant time comparison.

```sh
curl -i -X POST http://localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -H 'X-API-Key: local-dev-key-change-me' \
  -d '{"customer_name":"Ada Lovelace","amount":42}'

curl -i http://localhost:8080/orders/ORDER_ID \
  -H 'X-API-Key: local-dev-key-change-me'
```

`POST /orders` returns 201 and an order with status `created`; `GET /orders/{id}` returns the latest status, which becomes `notified` after the worker handles the event. Missing API keys receive 401, invalid input gets 400, and missing IDs get 404. The UI form is served at `/` and submits same-origin to `/ui/orders`; it never contains the API key.

## Event flow and delivery

The order service validates input and inserts the order and its `order.created` outbox row in one PostgreSQL transaction. A polling goroutine reads pending rows in batches of ten, publishes the minimal event `{order_id, amount, created_at}` keyed by order ID, and marks each row published only after Kafka acknowledges it. A publish error leaves the row pending for the next poll. A crash after publish but before marking may publish a duplicate; consumers should therefore be idempotent.

The Node consumer uses group `notification-worker` and manual offset commits. It calls `GetOrder`, logs a simulated notification, calls idempotent `MarkNotified`, then commits the next offset. Failures retry up to three total attempts. After the last failure it writes the original event plus `error`, `attempts`, and `failed_at` to `order.created.dlq`; it commits the original offset only after that publish succeeds. A DLQ publish failure leaves the source offset uncommitted. The DLQ has no automatic consumer.

To inspect the DLQ:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic order.created.dlq --from-beginning
```

To replay DLQ records, keep both `order-service` and `notification-worker` running so replayed events can be consumed and marked `notified`. The command uses a fresh consumer group on every run, reads the DLQ records that exist when it starts, and exits when it reaches that end offset. Replay all records with:

```sh
docker compose run --rm --no-deps notification-worker npm run replay-dlq
```

Replay one order by its UUID:

```sh
docker compose run --rm --no-deps notification-worker npm run replay-dlq -- \
  --order-id 550e8400-e29b-41d4-a716-446655440000
```

The command prints each replayed `order_id` and a scanned/replayed count. Check `docker compose logs -f notification-worker order-service` and refresh <http://localhost:8080> to see the order status. Replaying an event is safe for this demo because `MarkNotified` is idempotent: an order already marked `notified` stays `notified` and its cache entry is invalidated again. Replay only after correcting the failure cause; no DLQ record is deleted by this command.

## Logs and configuration

```sh
docker compose logs -f order-service notification-worker
```

Both processes write structured JSON to stdout. The Go service logs order creation, outbox results and cache fallbacks; the worker logs receipt, notification, retries and DLQ. `API_KEY` is the only configurable secret and defaults to an explicitly development-only value. Available settings are in [.env.example](.env.example); `OUTBOX_POLL_INTERVAL` accepts a Go duration such as `1s`. Infrastructure credentials in Compose are local demo defaults.

## Tests

```sh
go test ./...
cd notification-worker && npm test
docker compose config
```

Go tests use a fake repository and Kafka writer. Node tests inject gRPC, Kafka and commit functions; no database or broker is required.

## Design decisions and tradeoffs

- The outbox loop shares the Go process and database connection setup to keep this demo at two app services. A dedicated publisher would be a reasonable production split.
- Kafka has one partition to keep ordering and local operations obvious. To scale, increase the topic partition count and run multiple consumer instances in group `notification-worker`; order-level ordering is retained only when all events for an order use the same key/partition. The one Go outbox publisher can remain, though duplicate sends remain possible across a crash boundary.
- Redis is an optional 60-second cache-aside layer. Reads and invalidation fall back safely when Redis is unavailable. Cache contents are not authoritative.
- The schema uses `CREATE TABLE IF NOT EXISTS` at startup rather than a migration framework. There is no schema versioning in this prototype.

## Security notes

The API key is required on REST endpoints and is never rendered in HTML or logged. Request bodies are bounded, query values are parameterized, Go templates escape user text, HTTP responses carry basic security headers, and the UI rejects cross-origin form posts when an `Origin` header is present. Do not expose the internal gRPC port or use the default key outside local development. This prototype has no user identity, TLS, rate limiting, full CSRF token/session flow, or Kafka authentication; those need to be added before public or multi-tenant use. Treat logs and database contents as sensitive because customer names are stored.

## Proto scope

The shared contract is [`proto/order/v1/order.proto`](proto/order/v1/order.proto). Generated Go bindings are committed under `gen/order/v1`; regular Go builds do not need `protoc`. The Node worker loads the source proto at runtime via `@grpc/proto-loader`. This is a deliberately small contract with string timestamps and no compatibility policy or auth metadata; evolve it with versioning and compatibility checks before external clients depend on it.
