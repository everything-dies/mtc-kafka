package mtckafka

import (
	"context"
	"errors"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/everything-dies/mechanization-takes-command/factory"
	"github.com/everything-dies/mechanization-takes-command/platform"
)

const testTopic = "events"

type capture struct {
	mu       sync.Mutex
	messages []*sarama.ProducerMessage
}

func (c *capture) OnSend(m *sarama.ProducerMessage) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.messages = append(c.messages, m)
}
func (c *capture) first() *sarama.ProducerMessage {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.messages[0]
}

func brokerSink(t *testing.T, response sarama.MockResponse, timeout time.Duration, failures int, cooldown time.Duration, latency time.Duration, interceptor sarama.ProducerInterceptor) (*TopicSink, *sarama.MockBroker) {
	t.Helper()
	broker := sarama.NewMockBroker(t, 1)
	t.Cleanup(broker.Close)
	broker.SetLatency(latency)
	broker.SetHandlerByMap(map[string]sarama.MockResponse{
		"MetadataRequest": sarama.NewMockMetadataResponse(t).SetBroker(broker.Addr(), broker.BrokerID()).SetLeader(testTopic, 0, broker.BrokerID()),
		"ProduceRequest":  response,
	})
	config := sarama.NewConfig()
	config.Version = sarama.V0_11_0_0
	config.ApiVersionsRequest = false
	config.Producer.Retry.Max = 5
	config.Producer.RequiredAcks = sarama.NoResponse
	if interceptor != nil {
		config.Producer.Interceptors = []sarama.ProducerInterceptor{interceptor}
	}
	sink, err := OpenBroker([]string{broker.Addr()}, config, testTopic, timeout, failures, cooldown)
	if err != nil {
		t.Fatal(err)
	}
	if config.Producer.Retry.Max != 5 || config.Producer.RequiredAcks != sarama.NoResponse {
		t.Fatal("caller config modified")
	}
	t.Cleanup(func() {
		if err := sink.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return sink, broker
}

func produce(t *testing.T, code sarama.KError) *sarama.MockProduceResponse {
	return sarama.NewMockProduceResponse(t).SetError(testTopic, 0, code)
}
func requests(b *sarama.MockBroker) (count int) {
	for _, exchange := range b.History() {
		if _, ok := exchange.Request.(*sarama.ProduceRequest); ok {
			count++
		}
	}
	return
}

func TestPublish(t *testing.T) {
	c := &capture{}
	sink, broker := brokerSink(t, produce(t, sarama.ErrNoError), time.Second, 3, time.Second, 0, c)
	event := platform.Outbound{ID: "id", Topic: "changed", Region: "eu", Tenant: "tenant", TraceID: "trace", Body: []byte("body")}
	delivery := platform.Delivery{Sink: "audit"}
	if err := sink.Send(context.Background(), event, delivery); err != nil {
		t.Fatal(err)
	}
	m := c.first()
	key, _ := m.Key.Encode()
	body, _ := m.Value.Encode()
	headers := map[string]string{}
	for _, h := range m.Headers {
		headers[string(h.Key)] = string(h.Value)
	}
	want := map[string]string{"message-id": "id:audit", "event-id": "id", "sink": "audit", "event": "changed", "region": "eu", "tenant": "tenant", "trace-id": "trace"}
	if m.Topic != testTopic || string(key) != "id:audit" || string(body) != "body" || !maps.Equal(headers, want) {
		t.Fatalf("message = %#v, key %q, body %q, headers %v", m, key, body, headers)
	}
	if requests(broker) != 1 {
		t.Fatalf("produce requests = %d", requests(broker))
	}
	for _, exchange := range broker.History() {
		if req, ok := exchange.Request.(*sarama.ProduceRequest); ok && req.RequiredAcks != sarama.WaitForAll {
			t.Fatalf("acks = %v", req.RequiredAcks)
		}
	}
	if err := sink.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := sink.Send(context.Background(), event, delivery); !errors.Is(err, platform.ErrUnavailable) {
		t.Fatalf("send after close: %v", err)
	}
}

func TestBrokerErrorsAndBreaker(t *testing.T) {
	sink, broker := brokerSink(t, sarama.NewMockSequence(produce(t, sarama.ErrTopicAuthorizationFailed), produce(t, sarama.ErrNotLeaderForPartition), produce(t, sarama.ErrNotEnoughReplicasAfterAppend), produce(t, sarama.ErrNoError)), time.Second, 2, 100*time.Millisecond, 0, nil)
	for i, want := range []error{platform.ErrRejected, platform.ErrUnavailable, platform.ErrUnavailable, platform.ErrUnavailable} {
		err := sink.Send(context.Background(), platform.Outbound{ID: "id"}, platform.Delivery{})
		if !errors.Is(err, want) {
			t.Fatalf("send %d = %v, want %v", i, err, want)
		}
		if got := requests(broker); got != min(i+1, 3) {
			t.Fatalf("send %d requests = %d", i, got)
		}
	}
	time.Sleep(150 * time.Millisecond)
	if err := sink.Send(context.Background(), platform.Outbound{ID: "id"}, platform.Delivery{}); err != nil {
		t.Fatalf("after cooldown: %v", err)
	}
	if requests(broker) != 4 {
		t.Fatalf("requests after cooldown = %d", requests(broker))
	}
}

func TestTimeoutAndClose(t *testing.T) {
	sink, _ := brokerSink(t, produce(t, sarama.ErrNoError), 40*time.Millisecond, 3, time.Second, 200*time.Millisecond, nil)
	start := time.Now()
	if err := sink.Send(context.Background(), platform.Outbound{ID: "id"}, platform.Delivery{}); !errors.Is(err, platform.ErrTimeout) {
		t.Fatalf("send: %v", err)
	}
	if time.Since(start) > 180*time.Millisecond {
		t.Fatal("send did not return promptly")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := sink.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("close: %v", err)
	}
	if err := sink.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestOpenSink(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	sink, closeFn, err := OpenSink(nil, nil)(ctx, testTopic, factory.SinkPolicy{})
	if !errors.Is(err, context.Canceled) || sink != nil || closeFn != nil {
		t.Fatalf("open canceled: %v", err)
	}
	broker := sarama.NewMockBroker(t, 1)
	defer broker.Close()
	broker.SetHandlerByMap(map[string]sarama.MockResponse{"MetadataRequest": sarama.NewMockMetadataResponse(t).SetBroker(broker.Addr(), broker.BrokerID()).SetLeader(testTopic, 0, broker.BrokerID()), "ProduceRequest": produce(t, sarama.ErrNoError)})
	config := sarama.NewConfig()
	config.Version = sarama.V0_11_0_0
	config.ApiVersionsRequest = false
	sink, closeFn, err = OpenSink([]string{broker.Addr()}, config)(context.Background(), testTopic, factory.SinkPolicy{Timeout: time.Second, Failures: 2, Cooldown: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer closeFn(context.Background())
	if err := sink.Send(context.Background(), platform.Outbound{ID: "id"}, platform.Delivery{}); err != nil {
		t.Fatal(err)
	}
}
