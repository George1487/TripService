package config

import (
	"testing"
	"time"

	"github.com/joho/godotenv"
	"github.com/stretchr/testify/require"
)

func TestConfig_Validate(t *testing.T) {
	t.Parallel()
	validConfig := func() Config {
		return Config{
			HTTPAddr:        ":8080",
			LogLevel:        "info",
			ShutdownTimeout: 10 * time.Second,
			IdempotencyTTL:  24 * time.Hour,
			// #nosec G101 -- default local dev postgres connection string for test environment
			DatabaseURL:             "postgres://tripgo:tripgo@localhost:23032/tripgo?sslmode=disable",
			DatabaseMaxConns:        10,
			DatabaseMinConns:        2,
			DatabaseMaxConnLifetime: 30 * time.Minute,
			DatabaseConnectTimeout:  5 * time.Second,
			DatabaseQueryTimeout:    3 * time.Second,
			PositionCheckInterval:   30 * time.Second,
			PositionStaleAfter:      60 * time.Second,
			PositionWorkers:         4,
			PositionQueueSize:       100,
			PositionScanBatchSize:   100,
			PushHTTPURL:             "http://localhost:23809",
			PushRequestTimeout:      1 * time.Second,
			PushRetryMaxAttempts:    3,
			PushBackoffInitial:      100 * time.Millisecond,
			PushBackoffMax:          2 * time.Second,
			PushBackoffMultiplier:   2,
			PushBackoffJitter:       0.2,
			PushRateLimitRPS:        20,
			PushRateLimitBurst:      40,
			PushCBFailureThreshold:  5,
			PushCBOpenTimeout:       10 * time.Second,
			PushCBSuccessThreshold:  2,
			OutboxPollInterval:      time.Second,
			OutboxBatchSize:         100,
		}
	}

	type in struct{ set func(*Config) }
	type out struct{ assert func(*testing.T, error) }
	invalid := func(field string) out {
		return out{assert: func(t *testing.T, err error) { require.ErrorContains(t, err, field) }}
	}
	for _, tt := range []struct {
		name string
		in   in
		out  out
	}{
		{"zero failures", in{func(c *Config) { c.PushCBFailureThreshold = 0 }}, invalid("PushCBFailureThreshold")},
		{"negative pause", in{func(c *Config) { c.PushCBOpenTimeout = -time.Second }}, invalid("PushCBOpenTimeout")},
		{"zero successes", in{func(c *Config) { c.PushCBSuccessThreshold = 0 }}, invalid("PushCBSuccessThreshold")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			tt.in.set(&cfg)
			tt.out.assert(t, cfg.Validate())
		})
	}

	t.Run("valid config", func(t *testing.T) {
		t.Parallel()
		cfg := validConfig()
		if err := cfg.Validate(); err != nil {
			t.Fatalf("unexpected validation error: %v", err)
		}
	})

	t.Run("missing http addr", func(t *testing.T) {
		t.Parallel()
		cfg := validConfig()
		cfg.HTTPAddr = ""
		if err := cfg.Validate(); err == nil {
			t.Fatalf("expected error for empty HTTPAddr, got nil")
		}
	})

	t.Run("invalid log level", func(t *testing.T) {
		t.Parallel()
		cfg := validConfig()
		cfg.LogLevel = "verbose"
		if err := cfg.Validate(); err == nil {
			t.Fatalf("expected error for invalid LogLevel, got nil")
		}
	})

	t.Run("min conns greater than max conns", func(t *testing.T) {
		t.Parallel()
		cfg := validConfig()
		cfg.DatabaseMinConns = 15
		cfg.DatabaseMaxConns = 10
		if err := cfg.Validate(); err == nil {
			t.Fatalf("expected error for DatabaseMinConns > DatabaseMaxConns, got nil")
		}
	})

	t.Run("negative database min conns", func(t *testing.T) {
		t.Parallel()
		cfg := validConfig()
		cfg.DatabaseMinConns = -1
		if err := cfg.Validate(); err == nil {
			t.Fatalf("expected error for negative DatabaseMinConns, got nil")
		}
	})

	t.Run("non positive duration", func(t *testing.T) {
		t.Parallel()
		cfg := validConfig()
		cfg.ShutdownTimeout = 0
		if err := cfg.Validate(); err == nil {
			t.Fatalf("expected error for zero ShutdownTimeout, got nil")
		}
	})

	t.Run("invalid database url", func(t *testing.T) {
		t.Parallel()
		cfg := validConfig()
		cfg.DatabaseURL = "not-a-valid-url"
		if err := cfg.Validate(); err == nil {
			t.Fatalf("expected error for invalid DatabaseURL, got nil")
		}
	})
}

func TestConfig_Load(t *testing.T) {
	t.Setenv("OUTBOX_POLL_INTERVAL", "750ms")
	t.Setenv("OUTBOX_BATCH_SIZE", "25")
	t.Setenv("PUSH_RETRY_MAX_ATTEMPTS", "5")
	t.Setenv("PUSH_BACKOFF_INITIAL", "150ms")
	t.Setenv("PUSH_BACKOFF_MAX", "3s")
	t.Setenv("PUSH_BACKOFF_MULTIPLIER", "1.5")
	t.Setenv("PUSH_BACKOFF_JITTER", "0.3")
	t.Setenv("PUSH_RATE_LIMIT_RPS", "12.5")
	t.Setenv("PUSH_RATE_LIMIT_BURST", "25")
	t.Setenv("PUSH_CB_FAILURE_THRESHOLD", "8")
	t.Setenv("PUSH_CB_OPEN_TIMEOUT", "4s")
	t.Setenv("PUSH_CB_SUCCESS_THRESHOLD", "3")
	_ = godotenv.Load("../../.env")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("failed to load config from .env: %v", err)
	}
	if cfg == nil {
		t.Fatal("expected non-nil config")
	}
	require.Equal(t, 8, cfg.PushCBFailureThreshold)
	require.Equal(t, 4*time.Second, cfg.PushCBOpenTimeout)
	require.Equal(t, 3, cfg.PushCBSuccessThreshold)
	if cfg.OutboxPollInterval != 750*time.Millisecond || cfg.OutboxBatchSize != 25 {
		t.Fatal("outbox settings did not match environment variables")
	}
	if cfg.PushRetryMaxAttempts != 5 || cfg.PushBackoffInitial != 150*time.Millisecond ||
		cfg.PushBackoffMax != 3*time.Second || cfg.PushBackoffMultiplier != 1.5 ||
		cfg.PushBackoffJitter != 0.3 || cfg.PushRateLimitRPS != 12.5 || cfg.PushRateLimitBurst != 25 {
		t.Fatal("push settings did not match environment variables")
	}
}
