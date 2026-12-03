package service_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/kpenfound/hearsay/internal/config"
	"github.com/kpenfound/hearsay/internal/inbox"
	"github.com/kpenfound/hearsay/internal/service"
)

func TestControlRuntimeOwnership(t *testing.T) {
	for _, mode := range []string{"owner and remote client", "worker owner refused", "missing credential", "unretained storage"} {
		t.Run(mode, func(t *testing.T) {
			cfg := config.Default()
			cfg.Control.Mode, cfg.Control.Deployment = "owner", "test"
			cfg.Control.Directory, cfg.Control.Retained = t.TempDir(), true
			cfg.Control.Listen = "127.0.0.1:0"
			cfg.Control.TokenEnv = "HEARSAY_TEST_PRIVATE_CREDENTIAL"
			token := "private-runtime-test-credential-32bytes"
			if mode == "missing credential" {
				token = ""
			}
			t.Setenv(cfg.Control.TokenEnv, token)
			if mode == "unretained storage" {
				cfg.Control.Retained = false
			}
			backend, host, err := service.OpenControl(t.Context(), &cfg, mode != "worker owner refused")
			if mode != "owner and remote client" {
				if err == nil || backend != nil || host != nil {
					if host != nil {
						host.Close()
					}
					t.Fatalf("unsafe role accepted: backend=%T, host=%v, err=%v", backend, host, err)
				}
				return
			}
			if err != nil || backend == nil || host == nil {
				t.Fatalf("owner = %T, %v, %v", backend, host, err)
			}
			defer host.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			stopped := make(chan error, 1)
			go func() { stopped <- host.Run(ctx) }()
			clientCfg := cfg
			clientCfg.Control.Mode, clientCfg.Control.Directory = "client", ""
			clientCfg.Control.URL = "http://" + host.Address().String()
			client, extraHost, err := service.OpenControl(t.Context(), &clientCfg, false)
			if err != nil || client == nil || extraHost != nil {
				t.Fatalf("remote client = %T, %v, %v", client, extraHost, err)
			}
			receipt, err := client.Append(t.Context(), inbox.AppendRequest{Owner: "producer", Kind: "event", Identity: "one", Payload: []byte("durable")})
			if err != nil || receipt.Sequence != 1 {
				t.Fatalf("database-free runtime acceptance = %+v, %v", receipt, err)
			}
			record, err := backend.LookupReceipt(t.Context(), "producer", receipt.ID)
			if err != nil || record.Identity != "one" {
				t.Fatalf("owner cannot recover remote acceptance: %+v, %v", record, err)
			}
			if _, _, err := service.OpenControl(t.Context(), &cfg, true); !errors.Is(err, inbox.ErrStorage) {
				t.Fatalf("second runtime owner = %v", err)
			}
			cancel()
			select {
			case err := <-stopped:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("runtime host did not stop")
			}
			if err := host.Close(); err != nil {
				t.Fatal(err)
			}
			recovered, reopened, err := service.OpenControl(t.Context(), &cfg, true)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			record, err = recovered.LookupReceipt(t.Context(), "producer", receipt.ID)
			if err != nil || string(record.Payload) != "durable" {
				t.Fatalf("runtime restart lost accepted payload: %+v, %v", record, err)
			}
		})
	}
}
