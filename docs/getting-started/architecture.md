# Architecture

## Processing Model

### Delivery Guarantees
By default, delivery is at-most-once: events are not retried and alerts can be lost if processing is interrupted, for example by a crash.

With Kafka input and outputs, delivery can be at-least-once: if processing is interrupted, Inobi resumes from its last checkpoint. Events and alerts are not lost, but some alerts could be duplicated.

### State Management
Each Inobi instance keeps its own state (in-memory, BadgerDB on disk). A rule is stateful when it depends on local state, such as a window, a composite sequence, a risk score or a key-value entry. Stateless rules only look at the current event. For stateful rules, all related events must be sent to the same Inobi instance.

For example, with Kafka, Inobi instances that share a consumer group split the topic's partitions between them, which only suits stateless rules. For stateful rules, each instance should use its own consumer group, ideally with its own topic.

### Time
Windows can be tumbling (non-overlapping) or sliding (overlapping).

Time can be measured in two ways: processing time or event time.

Processing time uses arrival time and windows close based on the wall clock.

Event time uses timestamps embedded in events and windows close based on a watermark derived from the maximum observed event timestamp. Out-of-order events are accepted within a configurable grace period. If no events arrive for a defined period, the watermark advances to flush pending windows.

Event time windowing supports both real-time streams and historical data replay, since window advancement is driven by event timestamps rather than the wall clock.
