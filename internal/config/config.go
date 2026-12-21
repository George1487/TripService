package config

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/go-playground/validator/v10"
	"github.com/joho/godotenv"
)

var validate = validator.New()

type Config struct {
	GRPCAddr             string        `env:"GRPC_ADDR,notEmpty" envDefault:":9091"`
	PushTransport        string        `env:"PUSH_TRANSPORT,notEmpty" envDefault:"grpc" validate:"omitempty,oneof=grpc http"`
	PushGRPCAddr         string        `env:"PUSH_GRPC_ADDR"`
	BrokerBrokers        []string      `env:"BROKER_BROKERS,required,notEmpty" envSeparator:","`
	TripEventsTopic      string        `env:"TRIP_EVENTS_TOPIC,notEmpty" envDefault:"trip.events.v1"`
	TripCommandsTopic    string        `env:"TRIP_COMMANDS_TOPIC,notEmpty" envDefault:"trip.commands.v1"`
	TripCommandsDLQTopic string        `env:"TRIP_COMMANDS_DLQ_TOPIC,notEmpty" envDefault:"trip.commands.v1.dlq"`
	ConsumerGroup        string        `env:"CONSUMER_GROUP,notEmpty" envDefault:"trip-service"`
	ConsumerWorkers      int           `env:"CONSUMER_WORKERS" envDefault:"4" validate:"omitempty,gt=0"`
	BrokerTimeout        time.Duration `env:"BROKER_TIMEOUT" envDefault:"2s" validate:"omitempty,gt=0"`
	OutboxPollInterval   time.Duration `env:"OUTBOX_POLL_INTERVAL" envDefault:"1s" validate:"gt=0"`
	OutboxBatchSize      int           `env:"OUTBOX_BATCH_SIZE" envDefault:"100" validate:"gt=0"`
	LagInterval          time.Duration `env:"CONSUMER_LAG_INTERVAL" envDefault:"10s" validate:"omitempty,gt=0"`
	HTTPAddr             string        `env:"HTTP_ADDR,required,notEmpty" validate:"required"`
	LogLevel             string        `env:"LOG_LEVEL,required,notEmpty" validate:"required,oneof=debug info warn error DEBUG INFO WARN ERROR"`
	ShutdownTimeout      time.Duration `env:"SHUTDOWN_TIMEOUT,required" validate:"gt=0"`
	IdempotencyTTL       time.Duration `env:"IDEMPOTENCY_TTL" envDefault:"24h" validate:"gt=0"`

	DatabaseURL             string        `env:"DATABASE_URL,required,notEmpty" validate:"required,url"`
	DatabaseMaxConns        int32         `env:"DATABASE_MAX_CONNS,required" validate:"gt=0"`
	DatabaseMinConns        int32         `env:"DATABASE_MIN_CONNS,required" validate:"gte=0,ltefield=DatabaseMaxConns"`
	DatabaseMaxConnLifetime time.Duration `env:"DATABASE_MAX_CONN_LIFETIME,required" validate:"gt=0"`
	DatabaseConnectTimeout  time.Duration `env:"DATABASE_CONNECT_TIMEOUT,required" validate:"gt=0"`
	DatabaseQueryTimeout    time.Duration `env:"DATABASE_QUERY_TIMEOUT,required" validate:"gt=0"`

	OTelServiceName          string `env:"OTEL_SERVICE_NAME" envDefault:"trip-service"`
	OTelExporterOTLPEndpoint string `env:"OTEL_EXPORTER_OTLP_ENDPOINT"`
	OTelExporterOTLPProtocol string `env:"OTEL_EXPORTER_OTLP_PROTOCOL" envDefault:"http/protobuf"`
	OTelResourceAttributes   string `env:"OTEL_RESOURCE_ATTRIBUTES"`
	OTelTracesSampler        string `env:"OTEL_TRACES_SAMPLER" envDefault:"parentbased_always_on"`

	PositionCheckInterval time.Duration `env:"POSITION_CHECK_INTERVAL" envDefault:"30s" validate:"gt=0"`
	PositionStaleAfter    time.Duration `env:"POSITION_STALE_AFTER" envDefault:"60s" validate:"gt=0"`
	PositionWorkers       int           `env:"POSITION_WORKERS" envDefault:"4" validate:"gt=0"`
	PositionQueueSize     int           `env:"POSITION_QUEUE_SIZE" envDefault:"100" validate:"gt=0"`
	PositionScanBatchSize int           `env:"POSITION_SCAN_BATCH_SIZE" envDefault:"100" validate:"gt=0"`
	PushHTTPURL           string        `env:"PUSH_HTTP_URL" validate:"omitempty,url"`
	PushRequestTimeout    time.Duration `env:"PUSH_REQUEST_TIMEOUT" envDefault:"1s" validate:"gt=0"`

	PushRetryMaxAttempts   int           `env:"PUSH_RETRY_MAX_ATTEMPTS" envDefault:"3" validate:"gt=0"`
	PushBackoffInitial     time.Duration `env:"PUSH_BACKOFF_INITIAL" envDefault:"100ms" validate:"gt=0"`
	PushBackoffMax         time.Duration `env:"PUSH_BACKOFF_MAX" envDefault:"2s" validate:"gtefield=PushBackoffInitial"`
	PushBackoffMultiplier  float64       `env:"PUSH_BACKOFF_MULTIPLIER" envDefault:"2.0" validate:"gte=1"`
	PushBackoffJitter      float64       `env:"PUSH_BACKOFF_JITTER" envDefault:"0.2" validate:"gte=0,lte=1"`
	PushRateLimitRPS       float64       `env:"PUSH_RATE_LIMIT_RPS" envDefault:"20" validate:"gt=0"`
	PushRateLimitBurst     int           `env:"PUSH_RATE_LIMIT_BURST" envDefault:"40" validate:"gt=0"`
	PushCBFailureThreshold int           `env:"PUSH_CB_FAILURE_THRESHOLD" envDefault:"5" validate:"gt=0"`
	PushCBOpenTimeout      time.Duration `env:"PUSH_CB_OPEN_TIMEOUT" envDefault:"10s" validate:"gt=0"`
	PushCBSuccessThreshold int           `env:"PUSH_CB_SUCCESS_THRESHOLD" envDefault:"2" validate:"gt=0"`
}

func Load() (*Config, error) {
	_ = godotenv.Load()

	var cfg Config
	if err := env.Parse(&cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validate config: %w", err)
	}
	if cfg.ConsumerWorkers < 1 || cfg.BrokerTimeout <= 0 || cfg.LagInterval <= 0 {
		return nil, fmt.Errorf("CONSUMER_WORKERS, BROKER_TIMEOUT and CONSUMER_LAG_INTERVAL must be positive")
	}
	if cfg.PushTransport == "grpc" && cfg.PushGRPCAddr == "" {
		return nil, fmt.Errorf("PUSH_GRPC_ADDR is required for grpc push")
	}
	if cfg.PushTransport == "http" && cfg.PushHTTPURL == "" {
		return nil, fmt.Errorf("PUSH_HTTP_URL is required for http push")
	}

	return &cfg, nil
}

func (c *Config) Validate() error {
	if err := validate.Struct(c); err != nil {
		return fmt.Errorf("validate struct: %w", err)
	}
	return nil
}

func (c *Config) ParsedLogLevel() slog.Level {
	var level slog.Level
	if err := level.UnmarshalText([]byte(c.LogLevel)); err != nil {
		return slog.LevelInfo
	}
	return level
}
