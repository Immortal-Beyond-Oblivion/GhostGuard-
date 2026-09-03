package config

import (
	"time"

	"github.com/kelseyhightower/envconfig"
)

// Config is loaded once at startup from environment variables.
type Config struct {
	HTTPAddr           string        `envconfig:"HTTP_ADDR" default:":8080"`
	DatabaseURL         string        `envconfig:"DATABASE_URL" required:"true"`
	QueueCapacity       int           `envconfig:"QUEUE_CAPACITY" default:"512"`
	WorkerCount         int           `envconfig:"WORKER_COUNT" default:"32"`
	ProbeTimeout        time.Duration `envconfig:"PROBE_TIMEOUT" default:"10s"`
	LeaseDuration       time.Duration `envconfig:"LEASE_DURATION" default:"30s"`
	ReaperInterval      time.Duration `envconfig:"REAPER_INTERVAL" default:"15s"`
	RetryBaseDelay      time.Duration `envconfig:"RETRY_BASE_DELAY" default:"500ms"`
	RetryMaxDelay       time.Duration `envconfig:"RETRY_MAX_DELAY" default:"2m"`
	DefaultMaxAttempts  int           `envconfig:"DEFAULT_MAX_ATTEMPTS" default:"5"`
	ShutdownGracePeriod time.Duration `envconfig:"SHUTDOWN_GRACE_PERIOD" default:"20s"`
}

func Load() (Config, error) {
	var c Config
	if err := envconfig.Process("", &c); err != nil {
		return Config{}, err
	}
	return c, nil
}
