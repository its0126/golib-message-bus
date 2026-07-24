package impl

import (
	"context"
	"testing"
	"time"

	"github.com/Shopify/sarama"
	"github.com/golibs-starter/golib-message-bus/kafka/core"
)

type recordingConsumerHandler struct {
	calls int
}

func (h *recordingConsumerHandler) HandlerFunc(*core.ConsumerMessage) {
	h.calls++
}

func (*recordingConsumerHandler) Close() {}

type closedMessagesSession struct {
	sarama.ConsumerGroupSession
}

func (closedMessagesSession) Context() context.Context {
	return context.Background()
}

type closedMessagesClaim struct {
	sarama.ConsumerGroupClaim
	messages <-chan *sarama.ConsumerMessage
}

func (c closedMessagesClaim) Messages() <-chan *sarama.ConsumerMessage {
	return c.messages
}

func TestConsumerGroupHandler_ConsumeClaimReturnsWhenMessagesChannelIsClosed(t *testing.T) {
	messages := make(chan *sarama.ConsumerMessage)
	close(messages)

	handler := &recordingConsumerHandler{}
	consumerGroupHandler := NewConsumerGroupHandler(nil, handler, nil)
	done := make(chan error, 1)

	go func() {
		done <- consumerGroupHandler.ConsumeClaim(
			closedMessagesSession{},
			closedMessagesClaim{messages: messages},
		)
	}()

	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ConsumeClaim() error = %v, want nil", err)
		}
	case <-timer.C:
		t.Fatal("ConsumeClaim() did not return after Messages channel closed")
	}

	if handler.calls != 0 {
		t.Fatalf("handler calls = %d, want 0", handler.calls)
	}
}
