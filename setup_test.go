package cephrgw

import (
	"testing"
	"time"

	"github.com/coredns/caddy"
)

func TestParseConfigValid(t *testing.T) {
	corefile := `cephrgw s3.ceph.example.com {
		zonegroup_template s3.{zonegroup}.ceph.example.com
		zonegroup us-east s3.us-east-override.ceph.example.com
		zonegroup zg-eu-id s3.eu-west.ceph.example.com
		endpoint https://rgw-1.ceph.example.com:443 https://rgw-2.ceph.example.com:443
		endpoint https://rgw-3.ceph.example.com:443
		admin_path /admin
		access_key AKIA123
		secret_key SECRET456
		region us-west-2
		tls_insecure_skip_verify true
		default_zonegroup master
		unknown_bucket default
		apex default
		period_autodiscover false
		period_refresh 10m
		sync_interval 45s
		sync_page_size 500
		mdlog_endpoint https://master-rgw-1.ceph.example.com:443 https://master-rgw-2.ceph.example.com:443
		mdlog_autodiscover_master false
		mdlog_interval 3s
		mdlog_concurrency 4
		mdlog_max_entries 250
		cache_ttl 2m
		negative_cache_ttl 15s
		lookup_timeout 5s
		ttl 60
		fallthrough
	}`

	c := caddy.NewTestController("dns", corefile)
	cfg, err := parseConfig(c)
	if err != nil {
		t.Fatalf("parseConfig failed: %v", err)
	}

	if cfg.GlobalFQDN != "s3.ceph.example.com." {
		t.Errorf("GlobalFQDN = %q", cfg.GlobalFQDN)
	}
	if cfg.ZonegroupTemplate != "s3.{zonegroup}.ceph.example.com" {
		t.Errorf("ZonegroupTemplate = %q", cfg.ZonegroupTemplate)
	}
	if got := cfg.ZonegroupOverrides["us-east"]; got != "s3.us-east-override.ceph.example.com." {
		t.Errorf("override us-east = %q", got)
	}
	if len(cfg.Endpoints) != 3 {
		t.Errorf("len(Endpoints) = %d, want 3", len(cfg.Endpoints))
	}
	if cfg.Region != "us-west-2" {
		t.Errorf("Region = %q", cfg.Region)
	}
	if !cfg.TLSInsecureSkipVerify {
		t.Errorf("TLSInsecureSkipVerify = false, want true")
	}
	if cfg.PeriodAutoDiscover {
		t.Errorf("PeriodAutoDiscover = true, want false")
	}
	if cfg.PeriodRefresh != 10*time.Minute {
		t.Errorf("PeriodRefresh = %v", cfg.PeriodRefresh)
	}
	if cfg.SyncInterval != 45*time.Second {
		t.Errorf("SyncInterval = %v", cfg.SyncInterval)
	}
	if cfg.SyncPageSize != 500 {
		t.Errorf("SyncPageSize = %d", cfg.SyncPageSize)
	}
	if len(cfg.MDLogEndpoints) != 2 {
		t.Errorf("len(MDLogEndpoints) = %d, want 2", len(cfg.MDLogEndpoints))
	}
	if cfg.MDLogAutoDiscoverMaster {
		t.Errorf("MDLogAutoDiscoverMaster = true, want false")
	}
	if cfg.MDLogInterval != 3*time.Second {
		t.Errorf("MDLogInterval = %v", cfg.MDLogInterval)
	}
	if cfg.MDLogConcurrency != 4 {
		t.Errorf("MDLogConcurrency = %d", cfg.MDLogConcurrency)
	}
	if cfg.MDLogMaxEntries != 250 {
		t.Errorf("MDLogMaxEntries = %d", cfg.MDLogMaxEntries)
	}
	if cfg.CacheTTL != 2*time.Minute {
		t.Errorf("CacheTTL = %v", cfg.CacheTTL)
	}
	if cfg.NegativeCacheTTL != 15*time.Second {
		t.Errorf("NegativeCacheTTL = %v", cfg.NegativeCacheTTL)
	}
	if cfg.LookupTimeout != 5*time.Second {
		t.Errorf("LookupTimeout = %v", cfg.LookupTimeout)
	}
	if cfg.TTL != 60 {
		t.Errorf("TTL = %d", cfg.TTL)
	}
	if !cfg.Fall.Through("example.com.") {
		t.Errorf("expected fallthrough enabled")
	}
}

func TestParseConfigErrors(t *testing.T) {
	tests := []struct {
		name     string
		corefile string
	}{
		{
			name: "missing global_fqdn",
			corefile: `cephrgw {
				endpoint https://rgw.local
				access_key k
				secret_key s
			}`,
		},
		{
			name: "missing endpoint",
			corefile: `cephrgw {
				global_fqdn s3.ceph.example.com
				access_key k
				secret_key s
			}`,
		},
		{
			name: "missing keys",
			corefile: `cephrgw {
				global_fqdn s3.ceph.example.com
				endpoint https://rgw.local
			}`,
		},
		{
			name: "invalid endpoint scheme",
			corefile: `cephrgw {
				global_fqdn s3.ceph.example.com
				endpoint ftp://rgw.local
				access_key k
				secret_key s
			}`,
		},
		{
			name: "invalid unknown_bucket policy",
			corefile: `cephrgw {
				global_fqdn s3.ceph.example.com
				endpoint https://rgw.local
				access_key k
				secret_key s
				unknown_bucket bogus
			}`,
		},
		{
			name: "invalid apex policy",
			corefile: `cephrgw {
				global_fqdn s3.ceph.example.com
				endpoint https://rgw.local
				access_key k
				secret_key s
				apex nxdomain
			}`,
		},
		{
			name: "template without placeholder",
			corefile: `cephrgw {
				global_fqdn s3.ceph.example.com
				zonegroup_template s3.static.ceph.example.com
				endpoint https://rgw.local
				access_key k
				secret_key s
			}`,
		},
		{
			name: "self-loop zonegroup override",
			corefile: `cephrgw {
				global_fqdn s3.ceph.example.com
				zonegroup us-east s3.ceph.example.com
				endpoint https://rgw.local
				access_key k
				secret_key s
			}`,
		},
		{
			name: "no resolution method",
			corefile: `cephrgw {
				global_fqdn s3.ceph.example.com
				period_autodiscover false
				endpoint https://rgw.local
				access_key k
				secret_key s
			}`,
		},
		{
			name: "invalid mdlog_endpoint scheme",
			corefile: `cephrgw {
				global_fqdn s3.ceph.example.com
				endpoint https://rgw.local
				mdlog_endpoint ftp://master.local
				access_key k
				secret_key s
			}`,
		},
		{
			name: "invalid mdlog_concurrency",
			corefile: `cephrgw {
				global_fqdn s3.ceph.example.com
				endpoint https://rgw.local
				mdlog_concurrency 0
				access_key k
				secret_key s
			}`,
		},
		{
			name: "unknown directive",
			corefile: `cephrgw {
				global_fqdn s3.ceph.example.com
				endpoint https://rgw.local
				access_key k
				secret_key s
				not_a_real_option 123
			}`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := caddy.NewTestController("dns", tc.corefile)
			if _, err := parseConfig(c); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}
