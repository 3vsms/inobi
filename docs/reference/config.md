# Config

The main configuration file defines the input source, output destinations, rule locations, logging, and other operational settings.

## Overview

```yaml title="config.yaml"
input:
  type: file
  path: events.json

rules:
  directory: rules/

outputs:
  - type: stdout
```

**Top-Level Fields**

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `input` | :material-check-circle:{ .req } | Event source configuration |
| `outputs` | :material-check-circle:{ .req } | Alert destination(s) |
| `rules` | :material-check-circle:{ .req } | Directory containing detection rule files |
| `logging` | | Operational logging configuration |
| `scopes` | | Rule scoping configuration |
| `risk` |  | Risk-based alerting configuration |
| `functions` | | [Lite functions](udf.md#lite-functions) directory |
| `metrics` |  | Prometheus metrics configuration |
| `state` |  | Persistent state directory for key-value operations |
| `delivery` |  | `at-most-once` (default) or `at-least-once`, see [Delivery](#delivery) |
| `concurrency` |  | Parallel processing settings |
| `geoip` |  | GeoIP database configuration |
| `shutdown_timeout` |  | Maximum time to deliver pending alerts on shutdown (default: `10s`). |
</div>

!!! note "Relative paths"
    Relative paths are resolved from the config file's directory. Paths given on the command line are relative to the working directory.


## Input

### File

Reads JSON events from a local file, one event per line.

```yaml
input:
  type: file
  path: events.json
  start_position: resume
```

**Fields**

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `type` | :material-check-circle:{ .req } | Must be `file` |
| `path` | :material-check-circle:{ .req } | Path to JSON events file |
| `start_position` |  | `resume` (default), `beginning` or `end`. |
| `max_line_length` |  | Maximum line length in bytes (default: `65536`). |
| `throttle` |  | Rate limiting configuration |
</div>

#### Start position

| Value | Behavior |
|-------|----------|
| `resume` | Continue where the previous run stopped. A new, rotated or truncated file is read from the start. |
| `beginning` | Read the whole file on every start. |
| `end` | Read only lines written after start. |

### Kafka

Reads events from a Kafka topic using a consumer group.

```yaml
input:
  type: kafka
  brokers: [kafka:9092]
  topic: security-events
  consumer_group: inobi
  kafka_version: 2.0.0
  start_position: resume
```

**Fields**

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `type` | :material-check-circle:{ .req } | Must be `kafka` |
| `brokers` | :material-check-circle:{ .req } | List of Kafka broker addresses |
| `topic` | :material-check-circle:{ .req } | Kafka topic to consume from |
| `consumer_group` | :material-check-circle:{ .req } | Consumer group ID |
| `shared_group` |  | Set to `true` to let multiple instances share the consumer group and split the topic's partitions. Otherwise, an instance stops consuming while another instance is in the group |
| `kafka_version` | :material-check-circle:{ .req } | Kafka version (e.g., `2.0.0`, `3.0.0`). See [list](https://pkg.go.dev/github.com/IBM/sarama#pkg-variables)  |
| `start_position` |  | `resume` (default) continues from the committed offset. `beginning` and `end` start from the oldest or newest offset. With `at-least-once` delivery, Inobi resumes from its last checkpoint, so `beginning` and `end` only apply when there is no checkpoint yet |
| `tls` |  | TLS for broker connections. Same fields as the [socket output TLS](#tls_1) |
| `auth` |  | Authentication configuration |
| `throttle` |  | Rate limiting configuration |
</div>

#### Authentication

Optional SASL authentication for Kafka inputs and outputs.

```yaml
input:
  type: kafka
  auth:
    sasl:
      mechanism: SCRAM-SHA-256
      username: my-user
      password: my-pass
```

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `auth.sasl.mechanism` | :material-check-circle:{ .req } | SASL mechanism: `PLAIN`, `SCRAM-SHA-256`, or `SCRAM-SHA-512` |
| `auth.sasl.username` | :material-check-circle:{ .req } | SASL username |
| `auth.sasl.password` | :material-check-circle:{ .req } | SASL password |
</div>

### Socket

Listens for JSON events over TCP or Unix stream sockets. Each connection is handled concurrently, and events are read as newline-delimited lines.

```yaml
input:
  type: socket
  mode: tcp
  address: 0.0.0.0:9000
```

**Fields**

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `type` | :material-check-circle:{ .req } | Must be `socket` |
| `mode` | :material-check-circle:{ .req } | `tcp` or `unix` |
| `address` | Conditional | Listen address (e.g., `0.0.0.0:9000`). Required when `mode: tcp` |
| `path` | Conditional | Unix socket path. Required when `mode: unix` |
| `max_connections` |  | Maximum concurrent TCP connections. `0` or omitted means unlimited |
| `max_line_length` |  | Maximum line length in bytes (default: `65536` / 64 KB). Exceeding lines are dropped |
| `tls` |  | TLS configuration (TCP mode only) |
| `throttle` |  | Rate limiting configuration |
</div>

#### TLS

Optional TLS configuration for TCP socket listeners. Supports server-side TLS and mutual TLS (mTLS) for client certificate verification.

```yaml
input:
  type: socket
  mode: tcp
  address: 0.0.0.0:6514
  tls:
    cert_file: /etc/inobi/server.crt
    key_file: /etc/inobi/server.key
    ca_file: /etc/inobi/ca.crt
```

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `tls.cert_file` | :material-check-circle:{ .req } | Path to server certificate (PEM format) |
| `tls.key_file` | :material-check-circle:{ .req } | Path to server private key (PEM format) |
| `tls.ca_file` |  | Path to CA certificate for client verification (PEM format). Mutual TLS is enabled when set. |
</div>

#### Unix Socket

```yaml
input:
  type: socket
  mode: unix
  path: /var/run/inobi.sock
```

The socket file is created automatically on startup. Clients connect using standard Unix stream socket.

### Throttle

Optional rate limiting configuration that can be applied to inputs. Useful for testing or managing system load.

```yaml
input:
  throttle:
    enabled: true
    mode: backpressure
    max_events: 100
    period: 1s
    buffer_size: 1000
```

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `enabled` | :material-check-circle:{ .req } | Enable throttling |
| `mode` | :material-check-circle:{ .req } | `backpressure` (slows down reading) or `discard` (drops excess events) |
| `max_events` | :material-check-circle:{ .req } | Maximum events per period |
| `period` | :material-check-circle:{ .req } | Time period (e.g., `1s`, `100ms`) |
| `buffer_size` | :material-check-circle:{ .req } | Internal buffer size |
</div>

## Outputs

Inobi supports multiple outputs simultaneously. Each output receives the event types specified by its `events` field.

**Common Fields**

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `events` |  | Event types this output receives: `alerts`, `risk_events`, or both (default: `["alerts"]`) |
</div>

When [Risk-Based Alerting](risk.md) is enabled, you can route risk contribution events to a dedicated output, or combine both alerts and risk events in the same output:

```yaml
outputs:
  - type: kafka
    topic: security-alerts
    # events defaults to ["alerts"]

  - type: file
    path: risk-events.json
    events: ["risk_events"]

  - type: stdout
    indent: true
    events: ["alerts", "risk_events"]
```

### Standard Output

Prints alerts to stdout.

```yaml
outputs:
  - type: stdout
    indent: true
```

**Fields**

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `type` | :material-check-circle:{ .req } | Must be `stdout` |
| `indent` |  | If `true`, formats JSON with indentation (default: `false`) |
</div>

### File

Appends alerts to a local file, one JSON object per line. Supports optional size-based rotation.

```yaml
outputs:
  - type: file
    path: alerts.json
    max_size: 100
    max_files: 5
    compress: false
```

**Fields**

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `type` | :material-check-circle:{ .req } | Must be `file` |
| `path` | :material-check-circle:{ .req } | Path to output file (created if doesn't exist) |
| `max_size` |  | Maximum file size in megabytes before rotation. If `0` or omitted, rotation is disabled |
| `max_files` |  | Number of rotated files to keep (default: `5`) |
| `compress` |  | Gzip compress rotated files (default: `false`) |
</div>

When rotation is enabled, rotated files are stored alongside the original file.

### Kafka

Publishes alerts to a Kafka topic.

```yaml
outputs:
  - type: kafka
    brokers: [kafka:9092]
    topic: security-alerts
    kafka_version: 2.0.0
    buffer_size: 1000
    buffer_mode: block
```

**Fields**

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `type` | :material-check-circle:{ .req } | Must be `kafka` |
| `brokers` | :material-check-circle:{ .req } | List of Kafka broker addresses |
| `topic` | :material-check-circle:{ .req } | Kafka topic to publish alerts |
| `kafka_version` | :material-check-circle:{ .req } | Kafka version (e.g., `2.0.0`, `3.0.0`). See [list](https://pkg.go.dev/github.com/IBM/sarama#pkg-variables) |
| `buffer_size` |  | Maximum messages buffered when the broker is slow/unreachable (default: `1000`) |
| `buffer_mode` |  | `block` (default) or `drop`. In `block` mode, the pipeline stalls when the buffer is full. In `drop` mode, the oldest message is dropped |
| `tls` |  | TLS for broker connections. Same fields as the [socket output TLS](#tls_1) |
| `auth` |  | Authentication configuration. See [Authentication](#authentication). |
</div>

### HTTP

Sends alerts as HTTP requests to a remote endpoint. Supports custom headers, TLS, and automatic retries with exponential backoff.

```yaml
outputs:
  - type: http
    uri: https://alerts.example.local/api/ingest
    method: POST
    buffer_size: 1000
    buffer_mode: block
    allow_startup_failure: false
    headers:
      Authorization: Bearer my-token
      X-Source: inobi
    timeout: 10s
    tls:
      enabled: true
      ca_file: /etc/inobi/ca.crt
```

**Fields**

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `type` | :material-check-circle:{ .req } | Must be `http` |
| `uri` | :material-check-circle:{ .req } | Destination URL |
| `method` |  | HTTP method (default: `POST`) |
| `headers` |  | Map of custom HTTP headers to include in each request |
| `timeout` |  | Request timeout (default: `10s`) |
| `buffer_size` |  | Maximum messages buffered when the endpoint is slow/unreachable (default: `1000`) |
| `buffer_mode` |  | `block` (default) or `drop`. In `block` mode, the pipeline stalls when the buffer is full. In `drop` mode, the oldest message is dropped |
| `allow_startup_failure` |  | If `true`, Inobi starts even if the endpoint is unreachable (default: `false`) |
| `tls` |  | TLS for `https://` URIs. Same fields as the [socket output TLS](#tls_1). |
| `indent` |  | If `true`, formats JSON with indentation (default: `false`) |
</div>

All errors are retried indefinitely with backoff until the request succeeds or the engine shuts down. Poison messages (HTTP Status 400, 413, 422) are dropped since they indicate a permanently undeliverable payload.

### Socket

Sends alerts as newline-delimited JSON over a TCP or Unix stream socket. Inobi acts as a client, dialing out to a remote listener. Supports TLS and mutual TLS (mTLS).

```yaml
outputs:
  - type: socket
    mode: tcp
    address: "10.0.0.5:9000"
    buffer_size: 1000
    buffer_mode: block
    allow_startup_failure: false
    tls:
      enabled: true
      ca_file: /etc/inobi/ca.crt
      cert_file: /etc/inobi/client.crt
      key_file: /etc/inobi/client.key
```

**Fields**

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `type` | :material-check-circle:{ .req } | Must be `socket` |
| `mode` | :material-check-circle:{ .req } | `tcp` or `unix` |
| `address` | Conditional | Remote address (e.g., `10.0.0.5:9000`). Required when `mode: tcp` |
| `path` | Conditional | Unix socket path. Required when `mode: unix` |
| `buffer_size` |  | Maximum messages buffered when the connection is down (default: `1000`) |
| `buffer_mode` |  | `block` (default) or `drop`. In `block` mode, the pipeline stalls when the buffer is full. In `drop` mode, the oldest message is dropped |
| `allow_startup_failure` |  | If `true`, Inobi starts even if the socket is unreachable (default: `false`) |
| `tls` |  | TLS configuration |
| `indent` |  | If `true`, formats JSON with indentation (default: `false`) |
</div>

#### TLS

Optional TLS configuration for encrypted socket connections. Supports server certificate verification, custom CAs, and mutual TLS with client certificates.

```yaml
tls:
  enabled: true
  skip_verify: false
  ca_file: /etc/inobi/ca.crt
  cert_file: /etc/inobi/client.crt
  key_file: /etc/inobi/client.key
```

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `tls.enabled` | :material-check-circle:{ .req } | Enable TLS for the connection |
| `tls.skip_verify` |  | Skip server certificate verification (default: `false`) |
| `tls.ca_file` |  | Path to CA certificate for server verification (PEM format). If omitted, system CA pool is used |
| `tls.cert_file` |  | Path to client certificate for mTLS (PEM format) |
| `tls.key_file` |  | Path to client private key for mTLS (PEM format) |
</div>

#### Unix Socket

```yaml
outputs:
  - type: socket
    mode: unix
    path: /tmp/inobi.sock
```

#### Reconnection Behavior

If the connection is lost at runtime, Inobi reconnects automatically with backoff. Messages are buffered up to `buffer_size`. When the buffer is full, the behavior depends on `buffer_mode`:

- `block` (default): the pipeline stalls until the connection is restored and the buffer drains. In a multi-sink configuration, this blocks all sinks because they share the same upstream fan-out.
- `drop`: the oldest buffered message is dropped to make room for newer ones.

### Multiple Outputs

You can send alerts to multiple destinations:

```yaml
outputs:
  - type: stdout
    indent: true
  - type: file
    path: /var/log/inobi/alerts.json
```

## Rules

Specifies where Inobi loads detection rules from.

```yaml
rules:
  directory: rules/
```

**Fields**

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `directory` | :material-check-circle:{ .req } | Path to directory containing `.yaml` rule files |
</div>

Inobi loads all `.yaml` files in this directory at startup. Rule files can be nested in subdirectories.

## Functions

Loads [lite functions](udf.md#lite-functions), expression-only helpers defined in YAML and inlined into rules at rule compile time.

```yaml
functions:
  directory: functions/
```

**Fields**

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `directory` |  | Path to directory containing `.yaml` lite function files. If omitted, no lite functions are loaded |
</div>

Inobi loads all `.yaml` files in this directory at startup. Function files can be nested in subdirectories. Function names must be unique across all files.

## Logging

Controls Inobi's operational logging, not alert output. The logs are JSON-formatted.

```yaml
logging:
  type: file
  level: debug
  path: log.json
```

**Fields**

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `type` |  | `stdout` or `file` (default: `stdout`) |
| `level` |  | `debug`, `info`, `warn`, or `error` (default: `info`) |
| `path` | Conditional | Required if `type: file`. Path to log file |
</div>

## Scopes

Rule scoping is disabled by default. If scopes are loaded, all rules must reference valid scope definitions.

```yaml
scopes:
  directory: scopes/
```

**Fields**

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `directory` | | Path to directory containing `.yaml` scope definitions |
</div>

## Risk

Enables [Risk-Based Alerting](risk.md). When this section is present, rules with `risk` entries contribute scores to entities. When omitted, risk entries on rules are ignored.

```yaml
risk:
  alerts: true
  defaults:
    ttl: 1h
    decay: none
  thresholds:
    user:
      low: 25
      medium: 50
      high: 75
      critical: 90
      alert_level: medium
    ip:
      low: 20
      medium: 50
      high: 80
      critical: 100
```

### Alerts

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `alerts` |  | Enable risk threshold alert generation. Default: `true` when thresholds are defined, `false` otherwise. |
</div>

When `alerts` is `false`, risk scores are still accumulated and regular alerts are enriched with risk context (`risk` field), but no risk threshold alerts are generated.

### Defaults

Default values applied to risk entries that don't specify their own.

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `defaults.ttl` |  | Default contribution time-to-live (e.g., `30m`, `1h`, `24h`). Fallback: `1h` |
| `defaults.decay` |  | Default decay function: `none` or `linear`. Fallback: `none` |
</div>

### Thresholds

Risk score thresholds per entity type. When a threshold is crossed, a risk alert is generated (requires `alerts` to be enabled, the default when thresholds are defined). Thresholds also enrich regular alerts with a `level` field in the `risk` context, regardless of whether `alerts` is enabled.

All four levels must be defined for each entity type, in ascending order (`low` < `medium` < `high` < `critical`).

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `thresholds.<entity_type>.low` | :material-check-circle:{ .req } | Score threshold for `low` level |
| `thresholds.<entity_type>.medium` | :material-check-circle:{ .req } | Score threshold for `medium` level |
| `thresholds.<entity_type>.high` | :material-check-circle:{ .req } | Score threshold for `high` level |
| `thresholds.<entity_type>.critical` | :material-check-circle:{ .req } | Score threshold for `critical` level |
| `thresholds.<entity_type>.alert_level` |  | Minimum level that generates risk threshold alerts: `low`, `medium`, `high`, `critical`. Scores below this level are tracked and enrich regular alerts, but don't generate risk threshold alerts. |
</div>

The highest crossed threshold determines the level.

Risk events are routed to outputs using the `events` field on each output. See [Outputs](#outputs) for details.

## Metrics

Enables a Prometheus metrics endpoint.

```yaml
metrics:
  port: 8081
```

**Fields**

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `port` |  | HTTP port for `/metrics` endpoint. If `0` or omitted, metrics are disabled |
</div>

When enabled, metrics are available at `http://0.0.0.0:8081/metrics`.

## Delivery

Sets the delivery guarantee, see [Delivery Guarantees](../getting-started/architecture.md#delivery-guarantees).

```yaml
delivery: at-least-once
```

`at-least-once` requires a Kafka input and only Kafka outputs, with `kafka_version` 0.11.0 or later. It can't be combined with `buffer_mode: drop` or `throttle` mode `discard`, since both can drop events.

Alerts and risk events then have an `id` field, which is also their Kafka message key. An alert sent again after a restart usually has the same ID, so consumers can drop duplicates by it. Aggregation and composite rules should use `event_time` to keep their IDs consistent across replays.

If Kafka permanently rejects an alert, for example because it is too large for the topic, the error is logged and the alert is dropped.

## State

Configures persistent state storage directory for key-value operations.

```yaml
state:
  directory: ./state
  flush_interval: 1s
```

**Fields**

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `directory` |  | Directory for persistent state (default: `state` next to the config file) |
| `flush_interval` |  | How often state changes are written to disk (default: `1s`) |
</div>

The directory is created automatically if it doesn't exist.

By default, key-value state is kept in memory and written to disk in batches every `flush_interval`, and once more on shutdown. If the process crashes, changes from up to the last `flush_interval` are lost.

With `at-least-once` delivery, all state, including windows, is saved as a checkpoint every `flush_interval`. After an ungraceful shutdown, Inobi resumes from the last checkpoint.

## Concurrency

Controls parallelism for event processing.

```yaml
concurrency:
  parse_workers: 4
  match_workers: 2
  extended_match_workers: 2
  composite_workers: 2
```

**Fields**

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `parse_workers` |  | Number of JSON parsing workers (default: `1`) |
| `match_workers` |  | Number of `match` evaluation workers (default: `1`) |
| `extended_match_workers` |  | Number of `extended_match` evaluation workers (default: `1`) |
| `composite_workers` |  | Number of composite rule evaluation workers (default: `1`). |
</div>

## GeoIP

Configures GeoIP database settings.

```yaml
geoip:
  path: geo/GeoLite2-City.mmdb
```

**Fields**

<div class="nowrap-first" markdown="1">
| Field | Required | Description |
|-------|----------|-------------|
| `path` |  | Path to GeoIP database (supports MaxMind GeoLite2 and GeoIP2 databases) |
</div>

## Environment Variables

Any value in the main config file can reference an environment variable with `${VAR}`. If the variable might not be set, provide a default with `${VAR:-default}`.

```yaml
outputs:
  - type: http
    uri: ${ALERT_ENDPOINT}
    headers:
      Authorization: Bearer ${API_TOKEN}
    timeout: ${HTTP_TIMEOUT:-5s}

logging:
  level: ${LOG_LEVEL:-debug}
```
