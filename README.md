# Inobi
A performant, real-time security detection engine for streaming event data.

Events are ingested as JSON, evaluated against YAML-defined detection rules in real-time, and alerts are output to one or more configurable destinations.

## Key Features

- Deploys as a single binary without external dependencies.

- Supports multiple input and output types including files, Kafka, and sockets.

- Detection rules can perform per-event matching, time-windowed aggregations, or composite correlations, with all expressions written in [expr-lang](https://expr-lang.org/).

- Rules can contribute to per-entity risk scores, use persistent key-value state across events, and call custom functions written in Go or defined as expr expressions.

- A built-in test runner can be used to validate detection logic with declarative test cases.

## Documentation

The quickstart guide and full documentation are available on the [Inobi Docs](https://3vsms.github.io/inobi/) site.

## Rule Format
Rules are defined as YAML files:

```yaml
title: Login from anonymous network
id: 200
description: Increases user risk on login from a proxy, VPN, or Tor network.
level: info
status: experimental
type: event
alert: false
scopes: [auth]

detection:
  match: event.action == "login-success"
  extended_match:
    - >
      let rep = udf.IPReputation(event.source.ip) | project("ip_reputation");
      rep.proxy or rep.vpn or rep.tor

risk:
  - entity_type: user
    field: user.name
    score: 20
    ttl: 2h
    decay: linear
```

## Alert Format
Alerts are output as JSON:

```json
{
  "timestamp": "2030-12-01T17:59:25+02:00",
  "window": {
    "start": "2030-12-01T17:59:00+02:00",
    "end": "2030-12-01T17:59:20+02:00"
  },
  "rule": {
    "id": 100,
    "title": "Password spraying activity",
    "type": "aggregation",
    "level": "high",
    "status": "experimental",
    "description": "Possible password spraying attempt detected.",
    "file": "password-spray.yaml"
  },
  "event": {
    "distinct_users": {
      "count": 4,
      "per_second": 4,
      "sample": [
        "phopkins",
        "sara68"
      ]
    },
    "source": {
      "ip": "192.168.10.10"
    },
    "total_failures": 5
  }
}
```

## License
Apache License 2.0
