package cephrgw

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/coredns/coredns/plugin/pkg/fall"
	"github.com/miekg/dns"
)

const (
	// PluginName is the CoreDNS plugin identifier.
	PluginName = "cephrgw"

	DefaultAdminPath        = "/admin"
	DefaultRegion           = "us-east-1"
	DefaultTTL              = uint32(30)
	DefaultPeriodRefresh    = 5 * time.Minute
	DefaultSyncInterval     = 5 * time.Minute
	DefaultSyncPageSize     = 1000
	DefaultMDLogInterval    = 5 * time.Second
	DefaultMDLogConcurrency = 8
	DefaultMDLogMaxEntries  = 100
	DefaultCacheTTL         = 60 * time.Second
	DefaultNegativeCacheTTL = 10 * time.Second
	DefaultLookupTimeout    = 3 * time.Second
	DefaultZonegroupMaster  = "master"
)

// UnknownBucketPolicy controls how queries for buckets not found in RGW are answered.
type UnknownBucketPolicy string

const (
	// UnknownBucketDefault steers unknown buckets to the configured default/master zonegroup FQDN.
	UnknownBucketDefault UnknownBucketPolicy = "default"
	// UnknownBucketNXDOMAIN returns NXDOMAIN for unknown buckets.
	UnknownBucketNXDOMAIN UnknownBucketPolicy = "nxdomain"
	// UnknownBucketFallthrough passes unknown bucket queries to the next CoreDNS plugin.
	UnknownBucketFallthrough UnknownBucketPolicy = "fallthrough"
)

// ApexPolicy controls how queries for the bare global FQDN (e.g. s3.ceph.example.com) are answered.
type ApexPolicy string

const (
	// ApexDefault steers apex queries to the configured default/master zonegroup FQDN.
	ApexDefault ApexPolicy = "default"
	// ApexFallthrough passes apex queries to the next CoreDNS plugin.
	ApexFallthrough ApexPolicy = "fallthrough"
)

// Config holds all configuration options for the cephrgw CoreDNS plugin.
type Config struct {
	// GlobalFQDN is the global S3 FQDN (e.g. "s3.ceph.example.com.").
	GlobalFQDN string

	// ZonegroupTemplate is an optional FQDN template for zonegroups, e.g.
	// "s3.{zonegroup}.ceph.example.com" or "s{shard}.s3.{zonegroup}.ceph.example.com".
	// Supported placeholders: {zonegroup}, {api_name}, {id}, {shard}.
	ZonegroupTemplate string

	// ShuffleShards is the number of deterministic bucket shards used when {shard} is in ZonegroupTemplate.
	ShuffleShards int

	// ZonegroupVIPPools maps lowercased zonegroup name, api_name, or ID to its ECMP VIP pool(s).
	// When configured, CoreDNS inlines shuffle-sharded A/AAAA VIP records after CNAME answers and
	// serves direct A/AAAA queries for the zonegroup/shard FQDNs.
	ZonegroupVIPPools map[string]*VIPPool

	// VIPsPerBucket is the number of shuffle-sharded A/AAAA VIP records returned per shard/zonegroup.
	VIPsPerBucket int

	// ZonegroupOverrides maps lowercased zonegroup name, api_name, or ID to a normalized FQDN.
	ZonegroupOverrides map[string]string

	// Endpoints is the list of Ceph RGW Admin Ops API base URLs.
	Endpoints []string

	// AdminPath is the RGW Admin Ops entry point path (default "/admin").
	AdminPath string

	// AccessKey and SecretKey authenticate requests to the RGW Admin Ops API via AWS SigV4.
	AccessKey string
	SecretKey string

	// Region is the AWS SigV4 signing region (default "us-east-1").
	Region string

	// TLSInsecureSkipVerify disables TLS certificate verification for RGW endpoints.
	TLSInsecureSkipVerify bool

	// TLSCAFile is an optional path to a PEM-encoded CA bundle for RGW TLS verification.
	TLSCAFile string

	// DefaultZonegroup identifies the fallback zonegroup (name, api_name, ID, or "master").
	DefaultZonegroup string

	// UnknownBucketPolicy determines behavior when a bucket is not found in RGW.
	UnknownBucketPolicy UnknownBucketPolicy

	// ApexPolicy determines behavior for queries matching GlobalFQDN directly.
	ApexPolicy ApexPolicy

	// PeriodAutoDiscover enables auto-discovering zonegroup FQDNs from the RGW realm period.
	PeriodAutoDiscover bool

	// PeriodRefresh is how often the realm period is refreshed in the background.
	PeriodRefresh time.Duration

	// SyncInterval is how often a full bucket listing sync runs in the background (0 disables).
	SyncInterval time.Duration

	// SyncPageSize is the max-entries page size used when listing buckets from RGW.
	SyncPageSize int

	// MDLogEndpoints optionally overrides which RGW endpoints are polled for /admin/log?type=metadata.
	// When empty and MDLogAutoDiscoverMaster is true, the realm's metadata master zone endpoints are used.
	MDLogEndpoints []string

	// MDLogAutoDiscoverMaster enables discovering the metadata master zone's endpoints from the realm period
	// when MDLogEndpoints is not explicitly configured.
	MDLogAutoDiscoverMaster bool

	// MDLogInterval is how often mdlog shards are polled for incremental bucket changes (0 disables mdlog tailing).
	MDLogInterval time.Duration

	// MDLogConcurrency bounds how many mdlog shards are polled concurrently.
	MDLogConcurrency int

	// MDLogMaxEntries is the max-entries page size per mdlog shard poll.
	MDLogMaxEntries int

	// CacheTTL is the TTL for positive on-demand bucket lookups.
	CacheTTL time.Duration

	// NegativeCacheTTL is the TTL for negative (not found) on-demand bucket lookups.
	NegativeCacheTTL time.Duration

	// LookupTimeout is the timeout for on-demand RGW Admin Ops API lookups.
	LookupTimeout time.Duration

	// TTL is the DNS TTL (in seconds) returned on synthesized CNAME records.
	TTL uint32

	// Fall configures CoreDNS fallthrough zones.
	Fall fall.F
}

// DefaultConfig returns a Config populated with sensible defaults.
func DefaultConfig() Config {
	return Config{
		ZonegroupOverrides:      make(map[string]string),
		ZonegroupVIPPools:       make(map[string]*VIPPool),
		VIPsPerBucket:           DefaultVIPsPerBucket,
		AdminPath:               DefaultAdminPath,
		Region:              DefaultRegion,
		DefaultZonegroup:    DefaultZonegroupMaster,
		UnknownBucketPolicy: UnknownBucketDefault,
		ApexPolicy:          ApexDefault,
		PeriodAutoDiscover:      true,
		PeriodRefresh:           DefaultPeriodRefresh,
		SyncInterval:            DefaultSyncInterval,
		SyncPageSize:            DefaultSyncPageSize,
		MDLogAutoDiscoverMaster: true,
		MDLogInterval:           DefaultMDLogInterval,
		MDLogConcurrency:        DefaultMDLogConcurrency,
		MDLogMaxEntries:         DefaultMDLogMaxEntries,
		CacheTTL:                DefaultCacheTTL,
		NegativeCacheTTL:    DefaultNegativeCacheTTL,
		LookupTimeout:       DefaultLookupTimeout,
		TTL:                 DefaultTTL,
	}
}

// NormalizeAndValidate normalizes DNS names/paths and validates all configuration fields.
func (c *Config) NormalizeAndValidate() error {
	if strings.TrimSpace(c.GlobalFQDN) == "" {
		return fmt.Errorf("global_fqdn is required")
	}
	c.GlobalFQDN = normalizeFQDN(c.GlobalFQDN)
	if _, ok := dns.IsDomainName(c.GlobalFQDN); !ok || c.GlobalFQDN == "." {
		return fmt.Errorf("invalid global_fqdn %q", c.GlobalFQDN)
	}

	if c.ZonegroupOverrides == nil {
		c.ZonegroupOverrides = make(map[string]string)
	}
	normalizedOverrides := make(map[string]string, len(c.ZonegroupOverrides))
	for k, v := range c.ZonegroupOverrides {
		key := strings.ToLower(strings.TrimSpace(k))
		if key == "" {
			return fmt.Errorf("zonegroup override key cannot be empty")
		}
		fqdn := normalizeFQDN(v)
		if _, ok := dns.IsDomainName(fqdn); !ok || fqdn == "." {
			return fmt.Errorf("invalid zonegroup override FQDN %q for %q", v, k)
		}
		if fqdn == c.GlobalFQDN {
			return fmt.Errorf("zonegroup override FQDN for %q cannot equal global_fqdn %q", k, c.GlobalFQDN)
		}
		normalizedOverrides[key] = fqdn
	}
	c.ZonegroupOverrides = normalizedOverrides

	c.ZonegroupTemplate = strings.TrimSpace(c.ZonegroupTemplate)
	if c.ZonegroupTemplate != "" {
		if !strings.Contains(c.ZonegroupTemplate, "{zonegroup}") &&
			!strings.Contains(c.ZonegroupTemplate, "{api_name}") &&
			!strings.Contains(c.ZonegroupTemplate, "{id}") {
			return fmt.Errorf("zonegroup_template %q must contain at least one of {zonegroup}, {api_name}, or {id}", c.ZonegroupTemplate)
		}
		if strings.Contains(c.ZonegroupTemplate, "{shard}") && c.ShuffleShards == 0 {
			c.ShuffleShards = DefaultShuffleShards
		}
	}
	if c.ShuffleShards < 0 {
		return fmt.Errorf("shuffle_shards must be non-negative")
	}
	if c.VIPsPerBucket <= 0 {
		return fmt.Errorf("vips_per_bucket must be positive")
	}
	if c.ZonegroupVIPPools == nil {
		c.ZonegroupVIPPools = make(map[string]*VIPPool)
	}
	normalizedPools := make(map[string]*VIPPool, len(c.ZonegroupVIPPools))
	for k, pool := range c.ZonegroupVIPPools {
		key := strings.ToLower(strings.TrimSpace(k))
		if key == "" {
			return fmt.Errorf("zonegroup_vip_pool key cannot be empty")
		}
		if pool == nil || pool.Empty() {
			return fmt.Errorf("zonegroup_vip_pool for %q must contain at least one VIP address", k)
		}
		normalizedPools[key] = pool
	}
	c.ZonegroupVIPPools = normalizedPools

	if !c.PeriodAutoDiscover && c.ZonegroupTemplate == "" && len(c.ZonegroupOverrides) == 0 {
		return fmt.Errorf("at least one of period_autodiscover, zonegroup_template, or explicit zonegroup overrides must be configured")
	}

	if len(c.Endpoints) == 0 {
		return fmt.Errorf("at least one RGW endpoint is required")
	}
	for i, raw := range c.Endpoints {
		u, err := url.Parse(strings.TrimSpace(raw))
		if err != nil || u.Scheme == "" || u.Host == "" {
			return fmt.Errorf("invalid RGW endpoint %q", raw)
		}
		if u.Scheme != "http" && u.Scheme != "https" {
			return fmt.Errorf("unsupported RGW endpoint scheme %q in %q (must be http or https)", u.Scheme, raw)
		}
		c.Endpoints[i] = strings.TrimRight(u.String(), "/")
	}

	for i, raw := range c.MDLogEndpoints {
		u, err := url.Parse(strings.TrimSpace(raw))
		if err != nil || u.Scheme == "" || u.Host == "" {
			return fmt.Errorf("invalid RGW mdlog_endpoint %q", raw)
		}
		if u.Scheme != "http" && u.Scheme != "https" {
			return fmt.Errorf("unsupported RGW mdlog_endpoint scheme %q in %q (must be http or https)", u.Scheme, raw)
		}
		c.MDLogEndpoints[i] = strings.TrimRight(u.String(), "/")
	}

	c.AdminPath = "/" + strings.Trim(strings.TrimSpace(c.AdminPath), "/")
	if c.AdminPath == "/" {
		c.AdminPath = DefaultAdminPath
	}

	if strings.TrimSpace(c.AccessKey) == "" {
		return fmt.Errorf("access_key is required")
	}
	if strings.TrimSpace(c.SecretKey) == "" {
		return fmt.Errorf("secret_key is required")
	}

	if strings.TrimSpace(c.Region) == "" {
		c.Region = DefaultRegion
	}

	c.DefaultZonegroup = strings.TrimSpace(c.DefaultZonegroup)
	if c.DefaultZonegroup == "" {
		c.DefaultZonegroup = DefaultZonegroupMaster
	}

	switch c.UnknownBucketPolicy {
	case UnknownBucketDefault, UnknownBucketNXDOMAIN, UnknownBucketFallthrough:
	default:
		return fmt.Errorf("invalid unknown_bucket policy %q (must be default, nxdomain, or fallthrough)", c.UnknownBucketPolicy)
	}

	switch c.ApexPolicy {
	case ApexDefault, ApexFallthrough:
	default:
		return fmt.Errorf("invalid apex policy %q (must be default or fallthrough)", c.ApexPolicy)
	}

	if c.PeriodRefresh < 0 {
		return fmt.Errorf("period_refresh must be non-negative")
	}
	if c.SyncInterval < 0 {
		return fmt.Errorf("sync_interval must be non-negative")
	}
	if c.SyncPageSize <= 0 {
		return fmt.Errorf("sync_page_size must be positive")
	}
	if c.MDLogInterval < 0 {
		return fmt.Errorf("mdlog_interval must be non-negative")
	}
	if c.MDLogConcurrency <= 0 {
		return fmt.Errorf("mdlog_concurrency must be positive")
	}
	if c.MDLogMaxEntries <= 0 {
		return fmt.Errorf("mdlog_max_entries must be positive")
	}
	if c.CacheTTL < 0 {
		return fmt.Errorf("cache_ttl must be non-negative")
	}
	if c.NegativeCacheTTL < 0 {
		return fmt.Errorf("negative_cache_ttl must be non-negative")
	}
	if c.LookupTimeout <= 0 {
		return fmt.Errorf("lookup_timeout must be positive")
	}

	return nil
}

// normalizeFQDN lowercases and ensures a trailing dot.
func normalizeFQDN(name string) string {
	n := strings.TrimSpace(name)
	if n == "" {
		return ""
	}
	return dns.Fqdn(strings.ToLower(n))
}

// resolveZonegroupFQDN determines the DNS FQDN for a zonegroup using the precedence:
//  1. Explicit Corefile override (matched by ID, Name, or APIName)
//  2. ZonegroupTemplate (using Name, APIName, ID, and optional {shard} from bucket)
//  3. Period auto-discovery (non-global Hostnames, then non-IP/non-global Endpoints)
func (c *Config) resolveZonegroupFQDN(zg *Zonegroup, rawIdentifier, bucket string) (string, bool) {
	// 1. Explicit Corefile overrides
	candidates := zonegroupLookupKeys(zg, rawIdentifier)
	for _, key := range candidates {
		if fqdn, ok := c.ZonegroupOverrides[key]; ok && fqdn != "" && fqdn != c.GlobalFQDN {
			return fqdn, true
		}
	}

	// 2. Zonegroup FQDN template
	if c.ZonegroupTemplate != "" {
		zgName := rawIdentifier
		zgAPIName := rawIdentifier
		zgID := rawIdentifier
		if zg != nil {
			if zg.Name != "" {
				zgName = zg.Name
			}
			if zg.APIName != "" {
				zgAPIName = zg.APIName
			} else if zg.Name != "" {
				zgAPIName = zg.Name
			}
			if zg.ID != "" {
				zgID = zg.ID
			}
		}
		if zgName != "" || zgAPIName != "" || zgID != "" {
			shard := 0
			if c.ShuffleShards > 1 && bucket != "" {
				shard = BucketShard(bucket, c.ShuffleShards)
			}
			replacer := strings.NewReplacer(
				"{zonegroup}", strings.ToLower(zgName),
				"{api_name}", strings.ToLower(zgAPIName),
				"{id}", strings.ToLower(zgID),
				"{shard}", strconv.Itoa(shard),
			)
			rendered := normalizeFQDN(replacer.Replace(c.ZonegroupTemplate))
			if rendered != "" && rendered != "." && rendered != c.GlobalFQDN {
				if _, ok := dns.IsDomainName(rendered); ok {
					return rendered, true
				}
			}
		}
	}

	// 3. Period auto-discovery (hostnames, then endpoint hostnames)
	if c.PeriodAutoDiscover && zg != nil {
		for _, h := range zg.Hostnames {
			fqdn := normalizeFQDN(h)
			if fqdn == "" || fqdn == "." || fqdn == c.GlobalFQDN {
				continue
			}
			if isIPAddress(strings.TrimSuffix(fqdn, ".")) {
				continue
			}
			if _, ok := dns.IsDomainName(fqdn); ok {
				return fqdn, true
			}
		}
		for _, ep := range zg.Endpoints {
			u, err := url.Parse(strings.TrimSpace(ep))
			if err != nil || u.Hostname() == "" {
				continue
			}
			host := u.Hostname()
			if isIPAddress(host) {
				continue
			}
			fqdn := normalizeFQDN(host)
			if fqdn == "" || fqdn == "." || fqdn == c.GlobalFQDN {
				continue
			}
			if _, ok := dns.IsDomainName(fqdn); ok {
				return fqdn, true
			}
		}
	}

	return "", false
}

// resolveZonegroupVIPPool returns the configured VIPPool for a zonegroup, if any.
func (c *Config) resolveZonegroupVIPPool(zg *Zonegroup, rawIdentifier string) (*VIPPool, bool) {
	if len(c.ZonegroupVIPPools) == 0 {
		return nil, false
	}
	for _, key := range zonegroupLookupKeys(zg, rawIdentifier) {
		if pool, ok := c.ZonegroupVIPPools[key]; ok && !pool.Empty() {
			return pool, true
		}
	}
	return nil, false
}

func zonegroupLookupKeys(zg *Zonegroup, rawIdentifier string) []string {
	candidates := make([]string, 0, 4)
	if zg != nil {
		if zg.ID != "" {
			candidates = append(candidates, strings.ToLower(zg.ID))
		}
		if zg.Name != "" {
			candidates = append(candidates, strings.ToLower(zg.Name))
		}
		if zg.APIName != "" {
			candidates = append(candidates, strings.ToLower(zg.APIName))
		}
	}
	if rawIdentifier != "" {
		candidates = append(candidates, strings.ToLower(rawIdentifier))
	}
	return candidates
}

func isIPAddress(host string) bool {
	return net.ParseIP(host) != nil
}
