package cephrgw

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/coredns/caddy"
	"github.com/coredns/coredns/core/dnsserver"
	"github.com/coredns/coredns/plugin"
)

func init() {
	plugin.Register(PluginName, setup)
}

func setup(c *caddy.Controller) error {
	cfg, err := parseConfig(c)
	if err != nil {
		return plugin.Error(PluginName, err)
	}

	client, err := NewAdminClient(&cfg)
	if err != nil {
		return plugin.Error(PluginName, err)
	}

	store := NewBucketStore(&cfg, client)
	p := &CephRGW{
		Cfg:   cfg,
		Store: store,
	}

	c.OnStartup(func() error {
		store.Start()
		return nil
	})
	c.OnShutdown(func() error {
		store.Stop()
		return nil
	})

	dnsserver.GetConfig(c).AddPlugin(func(next plugin.Handler) plugin.Handler {
		p.Next = next
		return p
	})

	return nil
}

func parseConfig(c *caddy.Controller) (Config, error) {
	cfg := DefaultConfig()
	seenBlock := false

	for c.Next() {
		if seenBlock {
			return cfg, c.Err("cephrgw plugin can only be specified once per server block")
		}
		seenBlock = true

		// Optional inline global_fqdn argument: `cephrgw s3.ceph.example.com { ... }`
		args := c.RemainingArgs()
		if len(args) > 1 {
			return cfg, c.ArgErr()
		}
		if len(args) == 1 {
			cfg.GlobalFQDN = args[0]
		}

		for c.NextBlock() {
			directive := c.Val()
			switch directive {
			case "global_fqdn":
				if !c.NextArg() {
					return cfg, c.ArgErr()
				}
				cfg.GlobalFQDN = c.Val()
				if c.NextArg() {
					return cfg, c.ArgErr()
				}

			case "zonegroup_template":
				if !c.NextArg() {
					return cfg, c.ArgErr()
				}
				cfg.ZonegroupTemplate = c.Val()
				if c.NextArg() {
					return cfg, c.ArgErr()
				}

			case "shuffle_shards":
				if !c.NextArg() {
					return cfg, c.ArgErr()
				}
				n, err := strconv.Atoi(c.Val())
				if err != nil {
					return cfg, c.Errf("invalid shuffle_shards %q: %v", c.Val(), err)
				}
				cfg.ShuffleShards = n
				if c.NextArg() {
					return cfg, c.ArgErr()
				}

			case "vips_per_bucket":
				if !c.NextArg() {
					return cfg, c.ArgErr()
				}
				n, err := strconv.Atoi(c.Val())
				if err != nil {
					return cfg, c.Errf("invalid vips_per_bucket %q: %v", c.Val(), err)
				}
				cfg.VIPsPerBucket = n
				if c.NextArg() {
					return cfg, c.ArgErr()
				}

			case "zonegroup_vip_pool":
				args := c.RemainingArgs()
				if len(args) < 2 {
					return cfg, c.Err("zonegroup_vip_pool requires <name-or-id> <cidr-or-ip> [cidr-or-ip...]")
				}
				key := strings.ToLower(strings.TrimSpace(args[0]))
				pool := cfg.ZonegroupVIPPools[key]
				if pool == nil {
					pool = &VIPPool{}
					cfg.ZonegroupVIPPools[key] = pool
				}
				if err := pool.AddCIDRs(args[1:]); err != nil {
					return cfg, c.Errf("zonegroup_vip_pool %q: %v", args[0], err)
				}

			case "zonegroup":
				args := c.RemainingArgs()
				if len(args) != 2 {
					return cfg, c.Err("zonegroup requires <name-or-id> <fqdn>")
				}
				cfg.ZonegroupOverrides[strings.ToLower(strings.TrimSpace(args[0]))] = args[1]

			case "endpoint":
				args := c.RemainingArgs()
				if len(args) == 0 {
					return cfg, c.ArgErr()
				}
				cfg.Endpoints = append(cfg.Endpoints, args...)

			case "admin_path":
				if !c.NextArg() {
					return cfg, c.ArgErr()
				}
				cfg.AdminPath = c.Val()
				if c.NextArg() {
					return cfg, c.ArgErr()
				}

			case "access_key":
				if !c.NextArg() {
					return cfg, c.ArgErr()
				}
				cfg.AccessKey = c.Val()
				if c.NextArg() {
					return cfg, c.ArgErr()
				}

			case "secret_key":
				if !c.NextArg() {
					return cfg, c.ArgErr()
				}
				cfg.SecretKey = c.Val()
				if c.NextArg() {
					return cfg, c.ArgErr()
				}

			case "region":
				if !c.NextArg() {
					return cfg, c.ArgErr()
				}
				cfg.Region = c.Val()
				if c.NextArg() {
					return cfg, c.ArgErr()
				}

			case "tls_insecure_skip_verify":
				b, err := parseOptionalBool(c, true)
				if err != nil {
					return cfg, err
				}
				cfg.TLSInsecureSkipVerify = b

			case "tls_ca_file":
				if !c.NextArg() {
					return cfg, c.ArgErr()
				}
				cfg.TLSCAFile = c.Val()
				if c.NextArg() {
					return cfg, c.ArgErr()
				}

			case "default_zonegroup":
				if !c.NextArg() {
					return cfg, c.ArgErr()
				}
				cfg.DefaultZonegroup = c.Val()
				if c.NextArg() {
					return cfg, c.ArgErr()
				}

			case "unknown_bucket":
				if !c.NextArg() {
					return cfg, c.ArgErr()
				}
				cfg.UnknownBucketPolicy = UnknownBucketPolicy(strings.ToLower(c.Val()))
				if c.NextArg() {
					return cfg, c.ArgErr()
				}

			case "apex":
				if !c.NextArg() {
					return cfg, c.ArgErr()
				}
				cfg.ApexPolicy = ApexPolicy(strings.ToLower(c.Val()))
				if c.NextArg() {
					return cfg, c.ArgErr()
				}

			case "period_autodiscover":
				b, err := parseOptionalBool(c, true)
				if err != nil {
					return cfg, err
				}
				cfg.PeriodAutoDiscover = b

			case "period_refresh":
				d, err := parseDurationArg(c)
				if err != nil {
					return cfg, err
				}
				cfg.PeriodRefresh = d

			case "sync_interval":
				d, err := parseDurationArg(c)
				if err != nil {
					return cfg, err
				}
				cfg.SyncInterval = d

			case "sync_page_size":
				if !c.NextArg() {
					return cfg, c.ArgErr()
				}
				n, err := strconv.Atoi(c.Val())
				if err != nil {
					return cfg, c.Errf("invalid sync_page_size %q: %v", c.Val(), err)
				}
				cfg.SyncPageSize = n
				if c.NextArg() {
					return cfg, c.ArgErr()
				}

			case "mdlog_endpoint":
				args := c.RemainingArgs()
				if len(args) == 0 {
					return cfg, c.ArgErr()
				}
				cfg.MDLogEndpoints = append(cfg.MDLogEndpoints, args...)

			case "mdlog_autodiscover_master":
				b, err := parseOptionalBool(c, true)
				if err != nil {
					return cfg, err
				}
				cfg.MDLogAutoDiscoverMaster = b

			case "mdlog_interval":
				d, err := parseDurationArg(c)
				if err != nil {
					return cfg, err
				}
				cfg.MDLogInterval = d

			case "mdlog_concurrency":
				if !c.NextArg() {
					return cfg, c.ArgErr()
				}
				n, err := strconv.Atoi(c.Val())
				if err != nil {
					return cfg, c.Errf("invalid mdlog_concurrency %q: %v", c.Val(), err)
				}
				cfg.MDLogConcurrency = n
				if c.NextArg() {
					return cfg, c.ArgErr()
				}

			case "mdlog_max_entries":
				if !c.NextArg() {
					return cfg, c.ArgErr()
				}
				n, err := strconv.Atoi(c.Val())
				if err != nil {
					return cfg, c.Errf("invalid mdlog_max_entries %q: %v", c.Val(), err)
				}
				cfg.MDLogMaxEntries = n
				if c.NextArg() {
					return cfg, c.ArgErr()
				}

			case "cache_ttl":
				d, err := parseDurationArg(c)
				if err != nil {
					return cfg, err
				}
				cfg.CacheTTL = d

			case "negative_cache_ttl":
				d, err := parseDurationArg(c)
				if err != nil {
					return cfg, err
				}
				cfg.NegativeCacheTTL = d

			case "lookup_timeout":
				d, err := parseDurationArg(c)
				if err != nil {
					return cfg, err
				}
				cfg.LookupTimeout = d

			case "ttl":
				if !c.NextArg() {
					return cfg, c.ArgErr()
				}
				n, err := strconv.ParseUint(c.Val(), 10, 32)
				if err != nil {
					return cfg, c.Errf("invalid ttl %q: %v", c.Val(), err)
				}
				cfg.TTL = uint32(n)
				if c.NextArg() {
					return cfg, c.ArgErr()
				}

			case "fallthrough":
				cfg.Fall.SetZonesFromArgs(c.RemainingArgs())

			default:
				return cfg, c.Errf("unknown property %q", directive)
			}
		}
	}

	if err := cfg.NormalizeAndValidate(); err != nil {
		return cfg, fmt.Errorf("invalid configuration: %w", err)
	}
	return cfg, nil
}

func parseOptionalBool(c *caddy.Controller, defaultVal bool) (bool, error) {
	args := c.RemainingArgs()
	if len(args) == 0 {
		return defaultVal, nil
	}
	if len(args) > 1 {
		return false, c.ArgErr()
	}
	b, err := strconv.ParseBool(args[0])
	if err != nil {
		return false, c.Errf("invalid boolean %q: %v", args[0], err)
	}
	return b, nil
}

func parseDurationArg(c *caddy.Controller) (time.Duration, error) {
	if !c.NextArg() {
		return 0, c.ArgErr()
	}
	raw := c.Val()
	if c.NextArg() {
		return 0, c.ArgErr()
	}
	if raw == "0" {
		return 0, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, c.Errf("invalid duration %q: %v", raw, err)
	}
	return d, nil
}
