package kafka

import (
	"context"
	"github.com/IBM/sarama"
	"log"
	"sync"
	"time"
)

// ExampleHandler is your provided consumer group handler
type ExampleHandler struct {
	processedMessages []string
	mu                sync.Mutex
}

// Setup is run before consuming starts
func (e *ExampleHandler) Setup(session sarama.ConsumerGroupSession) error {
	log.Println("Consumer group session setup")
	return nil
}

// Cleanup is run after consuming ends
func (e *ExampleHandler) Cleanup(session sarama.ConsumerGroupSession) error {
	log.Println("Consumer group session cleanup")
	return nil
}

// ConsumeClaim reads messages from the partition and logs them
func (e *ExampleHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}

			go func() {
				log.Printf("Start Processing message: topic=%s offset=%d key=%s value=%s",
					msg.Topic, msg.Offset, string(msg.Key), string(msg.Value))
				e.mu.Lock()
				e.processedMessages = append(e.processedMessages, string(msg.Value))
				e.mu.Unlock()

				time.Sleep(3000 * time.Millisecond)
				log.Printf("Finished Processing message: topic=%s offset=%d key=%s value=%s",
					msg.Topic, msg.Offset, string(msg.Key), string(msg.Value))

			}()

			session.MarkMessage(msg, "")

		case <-session.Context().Done():
			log.Println("Shutdown signal received, finishing inflight messages")
			return nil
		}
	}
}

func StartConsumer(ctx context.Context, broker string, topic string, group string, handler *ExampleHandler) error {
	config := sarama.NewConfig()
	config.Version = sarama.V2_6_0_0
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin

	client, err := sarama.NewConsumerGroup([]string{broker}, group, config)
	if err != nil {
		return err
	}

	go func() {
		for {
			err := client.Consume(ctx, []string{topic}, handler)
			if err != nil {
				log.Printf("Consume error: %v", err)
			}
			if ctx.Err() != nil {
				return
			}
		}
	}()

	go func() {
		<-ctx.Done()
		log.Println("Shutdown signal received in consumer")
		client.Close()
	}()

	return nil
}
