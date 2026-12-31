# mtc-kafka

Kafka outbox sink for [mechanization-takes-command](https://github.com/everything-dies/mechanization-takes-command), using Sarama.

```go
sink, err := mtckafka.OpenBroker(brokers, nil, "events", 5*time.Second, 3, 30*time.Second)
if err != nil {
    return err
}
defer sink.Close(context.Background())
// Use sink as a platform.Sink.
```

`OpenSink(brokers, config)` also returns a policy-based opener and close function for custom host integration. Version v0.12.0 of the framework does not expose a sink-opener field on `host.Settings`.

The producer waits for all replicas and makes one publish attempt per delivery. Keys and headers carry the delivery identity and event metadata. Timeouts may occur after Kafka accepts a record; consumers should deduplicate by `message-id`. Closing waits for outstanding publishes, subject to the supplied context.

A nil configuration uses Sarama defaults with Kafka 0.11 enabled for headers. If supplying a config, set its version to 0.11 or newer. The Kafka package's compiled dependencies exclude cloud transports; the framework's published module graph still lists them.
