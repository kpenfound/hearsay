package db_test

import (
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/db"
)

func TestPoolPolicy(t *testing.T) {
	for _, tc := range []struct {
		name string
		url  string
		idle time.Duration
	}{
		{"initial expiry", "postgres://localhost/hearsay", 30 * time.Second},
		{"explicit expiry and ignored minimums", "postgres://localhost/hearsay?pool_max_conn_idle_time=2s&pool_min_conns=4&pool_min_idle_conns=3&pool_health_check_period=5m", 2 * time.Second},
		{"keyword parameters", "host=localhost dbname=hearsay pool_max_conn_idle_time=5s pool_min_conns=2", 5 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := db.PoolConfig(tc.url)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.MinConns != 0 || cfg.MinIdleConns != 0 || cfg.MaxConnIdleTime != tc.idle || cfg.HealthCheckPeriod > time.Second {
				t.Fatalf("pool policy: minimum=%d idle minimum=%d expiry=%v cleanup=%v", cfg.MinConns, cfg.MinIdleConns, cfg.MaxConnIdleTime, cfg.HealthCheckPeriod)
			}
		})
	}
}
