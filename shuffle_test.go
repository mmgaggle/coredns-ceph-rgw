package cephrgw

import (
	"fmt"
	"net/netip"
	"testing"

	"github.com/coredns/caddy"
	"github.com/miekg/dns"
)

func TestExpandVIPCIDR(t *testing.T) {
	// IPv4 /29 = 8 addresses -> 6 usable (skips .0 network and .7 broadcast).
	addrs, err := ExpandVIPCIDR("10.50.1.0/29", 1024)
	if err != nil {
		t.Fatalf("ExpandVIPCIDR /29: %v", err)
	}
	if len(addrs) != 6 || addrs[0] != netip.MustParseAddr("10.50.1.1") || addrs[5] != netip.MustParseAddr("10.50.1.6") {
		t.Fatalf("unexpected /29 addrs: %v", addrs)
	}

	// IPv4 /32 = 1 usable.
	single, err := ExpandVIPCIDR("10.50.1.10/32", 1024)
	if err != nil || len(single) != 1 || single[0] != netip.MustParseAddr("10.50.1.10") {
		t.Fatalf("unexpected /32 addrs: (%v, %v)", single, err)
	}

	// IPv6 /126 = 4 usable (all included).
	v6, err := ExpandVIPCIDR("2001:db8:50:1::/126", 1024)
	if err != nil || len(v6) != 4 {
		t.Fatalf("unexpected /126 addrs: (%v, %v)", v6, err)
	}
}

func TestServeDNSShuffleShardedVIPPools(t *testing.T) {
	p, _, cleanup := newTestPluginWithMockRGW(t, func(cfg *Config) {
		cfg.ZonegroupTemplate = "s{shard}.s3.{zonegroup}.ceph.example.com"
		cfg.ShuffleShards = 16
		cfg.VIPsPerBucket = 4
		usPool := &VIPPool{}
		if err := usPool.AddCIDRs([]string{"10.50.1.0/27", "2001:db8:50:1::/124"}); err != nil {
			t.Fatalf("usPool: %v", err)
		}
		euPool := &VIPPool{}
		if err := euPool.AddCIDRs([]string{"10.50.2.0/27", "2001:db8:50:2::/124"}); err != nil {
			t.Fatalf("euPool: %v", err)
		}
		cfg.ZonegroupVIPPools["us-east"] = usPool
		cfg.ZonegroupVIPPools["eu-west"] = euPool
	})
	defer cleanup()

	// 1. Bucket query for A returns CNAME to s{shard}.s3.eu-west... + 4 shuffle-sharded A records!
	code, msg, err := queryPlugin(t, p, "eu-logs.s3.ceph.example.com.", dns.TypeA)
	if err != nil || code != dns.RcodeSuccess {
		t.Fatalf("eu-logs A query failed: code=%d err=%v", code, err)
	}
	wantShard := BucketShard("eu-logs", 16)
	wantTarget := fmt.Sprintf("s%d.s3.eu-west.ceph.example.com.", wantShard)
	if len(msg.Answer) != 5 {
		t.Fatalf("expected 1 CNAME + 4 A records, got %d: %v", len(msg.Answer), msg.Answer)
	}
	cname, ok := msg.Answer[0].(*dns.CNAME)
	if !ok || cname.Target != wantTarget {
		t.Fatalf("Answer[0] = %v, want CNAME -> %s", msg.Answer[0], wantTarget)
	}

	inlinedIPs := make([]string, 0, 4)
	seen := make(map[string]struct{})
	for _, rr := range msg.Answer[1:] {
		a, ok := rr.(*dns.A)
		if !ok || a.Hdr.Name != wantTarget {
			t.Fatalf("unexpected RR %v", rr)
		}
		ipStr := a.A.String()
		if _, dup := seen[ipStr]; dup {
			t.Fatalf("duplicate IP %s in shuffle-sharded response", ipStr)
		}
		seen[ipStr] = struct{}{}
		inlinedIPs = append(inlinedIPs, ipStr)
	}

	// 2. Direct A query for the shard FQDN returns the EXACT SAME 4 VIPs (cache consistency!).
	code, directMsg, err := queryPlugin(t, p, wantTarget, dns.TypeA)
	if err != nil || code != dns.RcodeSuccess {
		t.Fatalf("direct shard A query failed: code=%d err=%v", code, err)
	}
	if len(directMsg.Answer) != 4 {
		t.Fatalf("expected 4 direct A records, got %d", len(directMsg.Answer))
	}
	for i, rr := range directMsg.Answer {
		a := rr.(*dns.A)
		if a.A.String() != inlinedIPs[i] {
			t.Fatalf("direct A[%d] = %s, want %s (must match CNAME-inlined order)", i, a.A.String(), inlinedIPs[i])
		}
	}

	// 3. Bucket query for AAAA returns CNAME + 4 shuffle-sharded IPv6 VIPs.
	code, v6Msg, err := queryPlugin(t, p, "photos.s3.ceph.example.com.", dns.TypeAAAA)
	if err != nil || code != dns.RcodeSuccess || len(v6Msg.Answer) != 5 {
		t.Fatalf("photos AAAA query got code=%d len=%d err=%v", code, len(v6Msg.Answer), err)
	}
	for _, rr := range v6Msg.Answer[1:] {
		if _, ok := rr.(*dns.AAAA); !ok {
			t.Fatalf("expected *dns.AAAA, got %T", rr)
		}
	}

	// 4. CNAME query returns only the CNAME RR (no A/AAAA records).
	code, cnameMsg, err := queryPlugin(t, p, "eu-logs.s3.ceph.example.com.", dns.TypeCNAME)
	if err != nil || code != dns.RcodeSuccess || len(cnameMsg.Answer) != 1 {
		t.Fatalf("CNAME query expected 1 RR, got %d (%v)", len(cnameMsg.Answer), cnameMsg.Answer)
	}
}

func TestParseConfigShuffleShardingDirectives(t *testing.T) {
	corefile := `cephrgw s3.ceph.example.com {
		zonegroup_template s{shard}.s3.{zonegroup}.ceph.example.com
		shuffle_shards 32
		vips_per_bucket 4
		zonegroup_vip_pool us-east 10.50.1.0/26 2001:db8:50:1::/122
		zonegroup_vip_pool eu-west 10.50.2.0/26
		endpoint https://rgw.local
		access_key k
		secret_key s
	}`
	c := caddy.NewTestController("dns", corefile)
	cfg, err := parseConfig(c)
	if err != nil {
		t.Fatalf("parseConfig: %v", err)
	}
	if cfg.ShuffleShards != 32 || cfg.VIPsPerBucket != 4 {
		t.Fatalf("ShuffleShards=%d VIPsPerBucket=%d", cfg.ShuffleShards, cfg.VIPsPerBucket)
	}
	usPool := cfg.ZonegroupVIPPools["us-east"]
	if usPool == nil || len(usPool.IPv4) != 62 || len(usPool.IPv6) != 64 {
		t.Fatalf("usPool sizes = (v4=%d, v6=%d), want (62, 64)", len(usPool.IPv4), len(usPool.IPv6))
	}
}
