package config

import (
	"os"
	"strings"
	"time"
)

var IST = time.FixedZone("IST", 330*60)

func Env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func Brokers() []string {
	brokers := strings.Split(Env("KAFKA_BROKERS", "localhost:9092"), ",")
	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
	}
	return brokers
}
