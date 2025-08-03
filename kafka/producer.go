package kafka

import (
	"fmt"
	"github.com/IBM/sarama"
	"log"
)

// SendTestMessages sends test messages to the Kafka topic
func SendTestMessages(broker, topic, prefix string, count int) error {
	config := sarama.NewConfig()
	config.Version = sarama.V2_6_0_0
	config.Producer.Return.Successes = true

	producer, err := sarama.NewSyncProducer([]string{broker}, config)
	if err != nil {
		return fmt.Errorf("failed to create producer: %w", err)
	}
	defer producer.Close()

	for i := 0; i < count; i++ {
		msg := &sarama.ProducerMessage{
			Topic: topic,
			Value: sarama.StringEncoder(fmt.Sprintf("%s message %d", prefix, i)),
		}
		_, _, err := producer.SendMessage(msg)
		if err != nil {
			return fmt.Errorf("failed to send message: %w", err)
		}
		log.Printf("Sent message: %s", msg.Value)
	}
	return nil
}
