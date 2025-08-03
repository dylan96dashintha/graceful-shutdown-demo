package test

import (
	"context"
	"fmt"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"log"
	"time"
)

func StartKafkaContainer(ctx context.Context) (string, testcontainers.Container, error) {
	kafkaPort := "9092"

	// Reserve a fixed port to avoid broken pipe due to mismatch
	hostPort := "19092"

	req := testcontainers.ContainerRequest{
		Image:        "bitnami/kafka:3.6.0",
		ExposedPorts: []string{fmt.Sprintf("%s:%s/tcp", hostPort, kafkaPort)},
		Env: map[string]string{
			"ALLOW_PLAINTEXT_LISTENER":                 "yes",
			"KAFKA_CFG_NODE_ID":                        "0",
			"KAFKA_CFG_PROCESS_ROLES":                  "broker,controller",
			"KAFKA_CFG_CONTROLLER_QUORUM_VOTERS":       "0@localhost:9093",
			"KAFKA_CFG_LISTENERS":                      "PLAINTEXT://:9092,CONTROLLER://:9093",
			"KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
			"KAFKA_CFG_INTER_BROKER_LISTENER_NAME":     "PLAINTEXT",
			"KAFKA_CFG_CONTROLLER_LISTENER_NAMES":      "CONTROLLER",
			"KAFKA_CFG_ADVERTISED_LISTENERS":           fmt.Sprintf("PLAINTEXT://localhost:%s", hostPort),
		},
		WaitingFor: wait.ForLog("Kafka Server started").WithStartupTimeout(60 * time.Second),
	}

	kafkaC, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		return "", nil, fmt.Errorf("failed to start container: %w", err)
	}

	broker := fmt.Sprintf("localhost:%s", hostPort)
	log.Println("Kafka broker running at:", broker)

	return broker, kafkaC, nil
}
