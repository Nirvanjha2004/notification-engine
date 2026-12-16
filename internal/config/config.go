package config

import (
	"os"
	"strconv"
	"time"
)

// Config holds runtime configuration for the Ingestion API.
type Config struct {
	HTTPPort        string
	DatabaseURL     string
	RedisAddr       string
	RateLimitRPS    float64
	RateLimitBurst  int
	IdempotencyTTL  time.Duration
	LogLevel        string
	ShutdownTimeout time.Duration
	DBMaxConns      int32
}

// Load reads configuration from environment variables with local development defaults.
func Load() Config {
	return Config{
		HTTPPort:        getEnv("HTTP_PORT", "8080"),
		DatabaseURL:     getEnv("DATABASE_URL", "postgres://notify:notify_secret@localhost:5432/notifications?sslmode=disable"),
		RedisAddr:       getEnv("REDIS_ADDR", "localhost:6379"),
		RateLimitRPS:    getEnvFloat("RATE_LIMIT_RPS", 200),
		RateLimitBurst:  getEnvInt("RATE_LIMIT_BURST", 200),
		IdempotencyTTL:  getEnvDuration("IDEMPOTENCY_TTL", 24*time.Hour),
		LogLevel:        getEnv("LOG_LEVEL", "info"),
		ShutdownTimeout: getEnvDuration("SHUTDOWN_TIMEOUT", 10*time.Second),
		DBMaxConns:      int32(getEnvInt("DB_MAX_CONNS", 20)),
	}
}

func getEnvFloat(key string, fallback float64) float64 {
	if v := os.Getenv(key); v != "" {
		if parsed, err := strconv.ParseFloat(v, 64); err == nil {
			return parsed
		}
	}
	return fallback
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil {
			return parsed
		}
	}
	return fallback
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if parsed, err := time.ParseDuration(v); err == nil {
			return parsed
		}
	}
	return fallback
}
