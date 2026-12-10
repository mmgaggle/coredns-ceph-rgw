package cephrgw

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/coredns/coredns/plugin/pkg/dnstest"
	"github.com/coredns/coredns/plugin/test"
	"github.com/miekg/dns"
)

type nextSpyHandler struct {
	called int
	rcode  int
}

func (n *nextSpyHandler) ServeDNS(ctx context.Context, w dns.ResponseWriter, r *dns.Msg) (int, error) {
	n.called++
	m := new(dns.Msg)
	m.SetRcode(r, n.rcode)
	_ = w.WriteMsg(m)
	return n.rcode, nil
}

func (n *nextSpyHandler) Name() string { return "spy" }

func newTestPluginWithMockRGW(t *testing.T, mutate func(*Config)) (*CephRGW, *nextSpyHandler, func()) {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/admin/realm/period":
			_, _ = w.Write([]byte(`{
				"id": "period-1",
				"epoch": 5,
				"master_zonegroup": "zg-us-uuid",
				"period_map": {
					"id": "period-1",
					"zonegroups": [
						{
							"id": "zg-us-uuid",
							"name": "us-east",
							"api_name": "us-east-1",
							"is_master": "true",
							"hostnames": ["s3.ceph.example.com", "s3.us-east.ceph.example.com"]
						},
						{
							"id": "zg-eu-uuid",
							"name": "eu-west",
							"api_name": "eu-west-1",
							"is_master": "false",
							"hostnames": ["s3.ceph.example.com", "s3.eu-west.ceph.example.com"]
						}
					]
				}
			}`))
		case "/admin/bucket":
			if b := r.URL.Query().Get("bucket"); b != "" {
				switch b {
				case "photos":
					_, _ = w.Write([]byte(`{"bucket":"photos","zonegroup":"zg-us-uuid"}`))
				case "eu-logs":
					_, _ = w.Write([]byte(`{"bucket":"eu-logs","zonegroup":"zg-eu-uuid"}`))
				case "my.dotted.bucket":
					_, _ = w.Write([]byte(`{"bucket":"my.dotted.bucket","zonegroup":"zg-eu-uuid"}`))
				case "broken-rgw":
					w.WriteHeader(http.StatusInternalServerError)
					_, _ = w.Write([]byte(`internal error`))
				default:
					w.WriteHeader(http.StatusNotFound)
					_, _ = w.Write([]byte(`{"Code":"NoSuchBucket"}`))
				}
				return
			}
			// Background bucket listing
			_, _ = w.Write([]byte(`{
				"buckets": [
					{"bucket":"photos","zonegroup":"zg-us-uuid"}
				],
				"count": 1,
				"truncated": false
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))

	cfg := DefaultConfig()
	cfg.GlobalFQDN = "s3.ceph.example.com"
	cfg.ZonegroupTemplate = "s3.{zonegroup}.ceph.example.com"
	cfg.Endpoints = []string{srv.URL}
	cfg.AccessKey = "test-access"
	cfg.SecretKey = "test-secret"
	cfg.TTL = 45
	if mutate != nil {
		mutate(&cfg)
	}
	if err := cfg.NormalizeAndValidate(); err != nil {
		srv.Close()
		t.Fatalf("NormalizeAndValidate: %v", err)
	}

	client, err := NewAdminClient(&cfg)
	if err != nil {
		srv.Close()
		t.Fatalf("NewAdminClient: %v", err)
	}

	store := NewBucketStore(&cfg, client)
	if err := store.RefreshPeriod(context.Background()); err != nil {
		srv.Close()
		t.Fatalf("RefreshPeriod: %v", err)
	}
	if err := store.SyncBuckets(context.Background()); err != nil {
		srv.Close()
		t.Fatalf("SyncBuckets: %v", err)
	}

	spy := &nextSpyHandler{rcode: dns.RcodeSuccess}
	p := &CephRGW{
		Next:  spy,
		Cfg:   cfg,
		Store: store,
	}
	return p, spy, srv.Close
}

func queryPlugin(t *testing.T, p *CephRGW, name string, qtype uint16) (int, *dns.Msg, error) {
	t.Helper()
	req := new(dns.Msg)
	req.SetQuestion(dns.Fqdn(name), qtype)
	rec := dnstest.NewRecorder(&test.ResponseWriter{})
	code, err := p.ServeDNS(context.Background(), rec, req)
	return code, rec.Msg, err
}

func assertCNAME(t *testing.T, msg *dns.Msg, wantOwner, wantTarget string, wantTTL uint32) {
	t.Helper()
	if msg == nil {
		t.Fatalf("expected DNS response message, got nil")
	}
	if msg.Rcode != dns.RcodeSuccess {
		t.Fatalf("rcode = %s, want NOERROR", dns.RcodeToString[msg.Rcode])
	}
	if !msg.Authoritative {
		t.Fatalf("expected Authoritative=true")
	}
	if len(msg.Answer) != 1 {
		t.Fatalf("len(Answer) = %d, want 1 (%v)", len(msg.Answer), msg.Answer)
	}
	cname, ok := msg.Answer[0].(*dns.CNAME)
	if !ok {
		t.Fatalf("Answer[0] is %T, want *dns.CNAME", msg.Answer[0])
	}
	if cname.Hdr.Name != wantOwner {
		t.Errorf("CNAME owner = %q, want %q", cname.Hdr.Name, wantOwner)
	}
	if cname.Target != wantTarget {
		t.Errorf("CNAME target = %q, want %q", cname.Target, wantTarget)
	}
	if cname.Hdr.Ttl != wantTTL {
		t.Errorf("CNAME TTL = %d, want %d", cname.Hdr.Ttl, wantTTL)
	}
}

func TestServeDNSBucketSteering(t *testing.T) {
	p, spy, cleanup := newTestPluginWithMockRGW(t, nil)
	defer cleanup()

	if !p.Ready() {
		t.Fatalf("plugin should be ready")
	}

	// Synced bucket in us-east.
	code, msg, err := queryPlugin(t, p, "photos.s3.ceph.example.com.", dns.TypeA)
	if err != nil || code != dns.RcodeSuccess {
		t.Fatalf("photos query failed: code=%d err=%v", code, err)
	}
	assertCNAME(t, msg, "photos.s3.ceph.example.com.", "s3.us-east.ceph.example.com.", 45)

	// On-demand bucket in eu-west (AAAA query).
	code, msg, err = queryPlugin(t, p, "eu-logs.s3.ceph.example.com.", dns.TypeAAAA)
	if err != nil || code != dns.RcodeSuccess {
		t.Fatalf("eu-logs query failed: code=%d err=%v", code, err)
	}
	assertCNAME(t, msg, "eu-logs.s3.ceph.example.com.", "s3.eu-west.ceph.example.com.", 45)

	// Dotted bucket name with mixed case (preserves original query casing in owner).
	code, msg, err = queryPlugin(t, p, "My.Dotted.Bucket.S3.Ceph.Example.Com.", dns.TypeCNAME)
	if err != nil || code != dns.RcodeSuccess {
		t.Fatalf("dotted bucket query failed: code=%d err=%v", code, err)
	}
	assertCNAME(t, msg, "My.Dotted.Bucket.S3.Ceph.Example.Com.", "s3.eu-west.ceph.example.com.", 45)

	// DS query for bucket subdomain returns NODATA.
	code, msg, err = queryPlugin(t, p, "photos.s3.ceph.example.com.", dns.TypeDS)
	if err != nil || code != dns.RcodeSuccess || len(msg.Answer) != 0 {
		t.Fatalf("DS query expected NODATA, got code=%d ans=%v err=%v", code, msg.Answer, err)
	}

	// Unrelated domain falls through to next plugin.
	code, _, err = queryPlugin(t, p, "www.example.com.", dns.TypeA)
	if err != nil || code != dns.RcodeSuccess || spy.called != 1 {
		t.Fatalf("unrelated domain expected fallthrough: code=%d spy=%d err=%v", code, spy.called, err)
	}

	// RGW 500 error returns SERVFAIL.
	code, _, _ = queryPlugin(t, p, "broken-rgw.s3.ceph.example.com.", dns.TypeA)
	if code != dns.RcodeServerFailure {
		t.Fatalf("broken-rgw expected SERVFAIL, got %d", code)
	}
}

func TestServeDNSUnknownBucketPolicies(t *testing.T) {
	t.Run("default_master", func(t *testing.T) {
		p, _, cleanup := newTestPluginWithMockRGW(t, func(cfg *Config) {
			cfg.UnknownBucketPolicy = UnknownBucketDefault
			cfg.DefaultZonegroup = "master"
		})
		defer cleanup()

		code, msg, err := queryPlugin(t, p, "brand-new-bucket.s3.ceph.example.com.", dns.TypeA)
		if err != nil || code != dns.RcodeSuccess {
			t.Fatalf("unknown bucket (default) failed: code=%d err=%v", code, err)
		}
		assertCNAME(t, msg, "brand-new-bucket.s3.ceph.example.com.", "s3.us-east.ceph.example.com.", 45)
	})

	t.Run("nxdomain", func(t *testing.T) {
		p, _, cleanup := newTestPluginWithMockRGW(t, func(cfg *Config) {
			cfg.UnknownBucketPolicy = UnknownBucketNXDOMAIN
		})
		defer cleanup()

		code, msg, err := queryPlugin(t, p, "brand-new-bucket.s3.ceph.example.com.", dns.TypeA)
		if err != nil || code != dns.RcodeNameError || msg.Rcode != dns.RcodeNameError {
			t.Fatalf("unknown bucket (nxdomain) got code=%d msg.Rcode=%v err=%v", code, msg.Rcode, err)
		}
	})

	t.Run("fallthrough", func(t *testing.T) {
		p, spy, cleanup := newTestPluginWithMockRGW(t, func(cfg *Config) {
			cfg.UnknownBucketPolicy = UnknownBucketFallthrough
		})
		defer cleanup()

		code, _, err := queryPlugin(t, p, "brand-new-bucket.s3.ceph.example.com.", dns.TypeA)
		if err != nil || code != dns.RcodeSuccess || spy.called != 1 {
			t.Fatalf("unknown bucket (fallthrough) got code=%d spy=%d err=%v", code, spy.called, err)
		}
	})
}

func TestServeDNSApexPolicies(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		p, spy, cleanup := newTestPluginWithMockRGW(t, func(cfg *Config) {
			cfg.ApexPolicy = ApexDefault
		})
		defer cleanup()

		code, msg, err := queryPlugin(t, p, "s3.ceph.example.com.", dns.TypeA)
		if err != nil || code != dns.RcodeSuccess {
			t.Fatalf("apex A failed: code=%d err=%v", code, err)
		}
		assertCNAME(t, msg, "s3.ceph.example.com.", "s3.us-east.ceph.example.com.", 45)

		// SOA/NS at apex still pass through to next plugin.
		code, _, err = queryPlugin(t, p, "s3.ceph.example.com.", dns.TypeSOA)
		if err != nil || code != dns.RcodeSuccess || spy.called != 1 {
			t.Fatalf("apex SOA should fall through: code=%d spy=%d err=%v", code, spy.called, err)
		}
	})

	t.Run("fallthrough", func(t *testing.T) {
		p, spy, cleanup := newTestPluginWithMockRGW(t, func(cfg *Config) {
			cfg.ApexPolicy = ApexFallthrough
		})
		defer cleanup()

		code, _, err := queryPlugin(t, p, "s3.ceph.example.com.", dns.TypeA)
		if err != nil || code != dns.RcodeSuccess || spy.called != 1 {
			t.Fatalf("apex fallthrough failed: code=%d spy=%d err=%v", code, spy.called, err)
		}
	})
}
