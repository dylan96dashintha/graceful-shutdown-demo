package kafka

import (
	"context"
	"fmt"
	"github.com/IBM/sarama"
	"github.com/graceful-shutdown-demo/test"
	"log"
	"testing"
	"time"
)

func TestKafkaConsumerGracefulShutdown(t *testing.T) {
	ctx := context.Background()
	broker, container, err := test.StartKafkaContainer(ctx)
	if err != nil {
		t.Fatalf("Failed to start Kafka container: %v", err)
	}
	defer container.Terminate(ctx)

	topic := "demo-topic"
	group := "demo-group"

	if err := CreateTopic(broker, topic); err != nil {
		t.Fatalf("Failed to create topic: %v", err)
	}

	// Prepare context with cancel
	ctx, cancel := context.WithCancel(ctx)

	// Use shared handler to inspect messages
	handler := &ExampleHandler{}
	if err := StartConsumer(ctx, broker, topic, group, handler); err != nil {
		t.Fatalf("Failed to start consumer: %v", err)
	}

	// Wait a moment for consumer to be ready
	time.Sleep(2 * time.Second)

	// Send initial batch of messages
	if err := SendTestMessages(broker, topic, "Initial", 5); err != nil {
		t.Fatalf("Failed to send initial messages: %v", err)
	}

	// Wait for them to be consumed for processing
	// not waiting for finish processing
	waitUntilMessagesConsumed(t, handler, 5, 5000*time.Millisecond)

	// Simulate shutdown
	log.Println("Simulating shutdown")
	cancel()

	// Wait a bit to ensure shutdown completes
	time.Sleep(5 * time.Second)

	// Record how many messages have been consumed
	handler.mu.Lock()
	consumedBefore := len(handler.processedMessages)
	handler.mu.Unlock()

	// Send another batch of messages after shutdown
	if err := SendTestMessages(broker, topic, "AfterShutdown", 5); err != nil {
		t.Fatalf("Failed to send post-shutdown messages: %v", err)
	}

	// Wait again to see if anything gets consumed - expected is not to consumed after while
	time.Sleep(10 * time.Second)

	handler.mu.Lock()
	consumedAfter := len(handler.processedMessages)
	handler.mu.Unlock()

	if consumedAfter > consumedBefore {
		t.Errorf("Consumer processed %d messages after shutdown", consumedAfter-consumedBefore)
	} else {
		log.Println("No messages consumed after shutdown.")
	}
}

// CreateTopic creates a Kafka topic programmatically
func CreateTopic(broker, topic string) error {
	config := sarama.NewConfig()
	config.Version = sarama.V2_6_0_0

	admin, err := sarama.NewClusterAdmin([]string{broker}, config)
	if err != nil {
		return fmt.Errorf("failed to create cluster admin: %w", err)
	}
	defer admin.Close()

	err = admin.CreateTopic(topic, &sarama.TopicDetail{
		NumPartitions:     1,
		ReplicationFactor: 1,
	}, false)
	if err != nil && err != sarama.ErrTopicAlreadyExists {
		return fmt.Errorf("failed to create topic: %w", err)
	}
	return nil
}

func waitUntilMessagesConsumed(t *testing.T, handler *ExampleHandler, expected int, timeout time.Duration) {
	start := time.Now()
	for {
		handler.mu.Lock()
		count := len(handler.processedMessages)
		handler.mu.Unlock()

		if count >= expected {
			log.Printf("Consumed %d messages", count)
			return
		}

		if time.Since(start) > timeout {
			t.Fatalf("Timeout waiting for %d messages, only got %d", expected, count)
		}
		time.Sleep(200 * time.Millisecond)
	}
}
