// Package mtckafka publishes outbox deliveries to Kafka.
package mtckafka

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/platform"
)

// TopicSink publishes deliveries to a Kafka topic.
type TopicSink struct {
	producer sarama.SyncProducer
	topic    string
	policy   factory.Policy
	breaker  *factory.Breaker
	mu       sync.Mutex
	closed   bool
	pending  sync.WaitGroup
	done     chan struct{}
	closeErr error
}

var _ platform.Sink = (*TopicSink)(nil)

// OpenBroker opens a single-attempt Kafka producer. A nil config uses Sarama defaults with header support.
func OpenBroker(brokers []string, config *sarama.Config, topic string, timeout time.Duration, failures int, cooldown time.Duration) (*TopicSink, error) {
	if config == nil {
		config = sarama.NewConfig()
		config.Version = sarama.V0_11_0_0
	}
	settings := *config
	settings.Producer.Retry.Max = 0
	settings.Producer.RequiredAcks = sarama.WaitForAll
	settings.Producer.Return.Successes = true
	settings.Producer.Return.Errors = true
	producer, err := sarama.NewSyncProducer(brokers, &settings)
	if err != nil {
		return nil, err
	}
	return &TopicSink{producer: producer, topic: topic, policy: factory.Policy{Timeout: timeout}, breaker: factory.NewBreaker(failures, cooldown), done: make(chan struct{})}, nil
}

// OpenSink returns a topic opener using the given broker configuration.
func OpenSink(brokers []string, config *sarama.Config) func(context.Context, string, factory.SinkPolicy) (platform.Sink, func(context.Context) error, error) {
	return func(ctx context.Context, topic string, policy factory.SinkPolicy) (platform.Sink, func(context.Context) error, error) {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		sink, err := OpenBroker(brokers, config, topic, policy.Timeout, policy.Failures, policy.Cooldown)
		if err != nil {
			return nil, nil, err
		}
		return sink, sink.Close, nil
	}
}

// Send publishes a delivery and waits for its acknowledgment or timeout.
func (sink *TopicSink) Send(ctx context.Context, event platform.Outbound, delivery platform.Delivery) error {
	key := event.DeliveryKey(delivery)
	message := &sarama.ProducerMessage{Topic: sink.topic, Key: sarama.StringEncoder(key), Value: sarama.ByteEncoder(append([]byte(nil), event.Body...))}
	for _, header := range [][2]string{{"message-id", key}, {"event-id", event.ID}, {"sink", delivery.Sink}, {"event", event.Topic}, {"region", event.Region}, {"tenant", event.Tenant}, {"trace-id", event.TraceID}} {
		message.Headers = append(message.Headers, sarama.RecordHeader{Key: []byte(header[0]), Value: []byte(header[1])})
	}
	_, err := factory.RunService(platform.WithTrace(ctx, event.TraceID), sink.policy, sink.breaker, false, func(callCtx context.Context) (struct{}, error) {
		sink.mu.Lock()
		if sink.closed {
			sink.mu.Unlock()
			return struct{}{}, platform.ErrUnavailable
		}
		if err := callCtx.Err(); err != nil {
			sink.mu.Unlock()
			return struct{}{}, platform.ErrTimeout
		}
		sink.pending.Add(1)
		sink.mu.Unlock()
		result := make(chan error, 1)
		go func() { defer sink.pending.Done(); _, _, err := sink.producer.SendMessage(message); result <- err }()
		select {
		case err := <-result:
			return struct{}{}, topicError(err)
		case <-callCtx.Done():
			return struct{}{}, platform.ErrTimeout
		}
	})
	if errors.Is(err, factory.ErrBreakerOpen) {
		return platform.ErrUnavailable
	}
	return err
}

func topicError(err error) error {
	if err == nil {
		return nil
	}
	var brokerError sarama.KError
	if errors.As(err, &brokerError) {
		switch brokerError {
		case sarama.ErrTopicAuthorizationFailed, sarama.ErrClusterAuthorizationFailed, sarama.ErrSASLAuthenticationFailed, sarama.ErrInvalidTopic, sarama.ErrMessageSizeTooLarge, sarama.ErrMessageSetSizeTooLarge, sarama.ErrInvalidRecord, sarama.ErrInvalidRequest, sarama.ErrPolicyViolation:
			return platform.ErrRejected
		case sarama.ErrRequestTimedOut:
			return platform.ErrTimeout
		}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return platform.ErrTimeout
	}
	return platform.ErrUnavailable
}

// Close stops admission and waits for in-flight publishes and producer shutdown.
func (sink *TopicSink) Close(ctx context.Context) error {
	sink.mu.Lock()
	if !sink.closed {
		sink.closed = true
		go func() { sink.pending.Wait(); sink.closeErr = sink.producer.Close(); close(sink.done) }()
	}
	sink.mu.Unlock()
	select {
	case <-sink.done:
		return sink.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}
