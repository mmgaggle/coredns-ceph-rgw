package cephrgw

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"net/netip"
	"sort"
	"strings"
)

const (
	// DefaultShuffleShards is used when zonegroup_template contains {shard} and shuffle_shards is unset.
	DefaultShuffleShards = 16
	// DefaultVIPsPerBucket is the number of A/AAAA records returned per bucket/shard from a VIP pool.
	DefaultVIPsPerBucket = 4
	// MaxVIPPoolSize bounds CIDR expansion to prevent accidental huge allocations (e.g., /16 or /64).
	MaxVIPPoolSize = 4096
)

// VIPPool holds the expanded IPv4 and IPv6 VIP addresses configured for a zonegroup.
type VIPPool struct {
	IPv4 []netip.Addr
	IPv6 []netip.Addr
}

// AddCIDRs parses and appends all usable host addresses from the provided CIDR strings or bare IPs.
func (p *VIPPool) AddCIDRs(raws []string) error {
	for _, raw := range raws {
		addrs, err := ExpandVIPCIDR(raw, MaxVIPPoolSize)
		if err != nil {
			return err
		}
		for _, addr := range addrs {
			if addr.Is4() {
				if !containsAddr(p.IPv4, addr) {
					p.IPv4 = append(p.IPv4, addr)
				}
			} else {
				if !containsAddr(p.IPv6, addr) {
					p.IPv6 = append(p.IPv6, addr)
				}
			}
		}
	}
	return nil
}

// Empty reports whether the pool has no IPv4 or IPv6 addresses.
func (p *VIPPool) Empty() bool {
	return p == nil || (len(p.IPv4) == 0 && len(p.IPv6) == 0)
}

// SelectIPv4 deterministically selects up to count IPv4 VIPs from the pool using
// Rendezvous (HRW) shuffle hashing keyed by key.
func (p *VIPPool) SelectIPv4(key string, count int) []netip.Addr {
	if p == nil || len(p.IPv4) == 0 || count <= 0 {
		return nil
	}
	return selectShuffleAddrs(p.IPv4, key, count)
}

// SelectIPv6 deterministically selects up to count IPv6 VIPs from the pool using
// Rendezvous (HRW) shuffle hashing keyed by key.
func (p *VIPPool) SelectIPv6(key string, count int) []netip.Addr {
	if p == nil || len(p.IPv6) == 0 || count <= 0 {
		return nil
	}
	return selectShuffleAddrs(p.IPv6, key, count)
}

// ExpandVIPCIDR expands a bare IP or CIDR block into usable VIP host addresses.
// For IPv4 blocks with prefix length < 31, network and broadcast addresses are excluded.
// For IPv4 /31, /32, and all IPv6 prefixes, every address in the CIDR is included.
func ExpandVIPCIDR(raw string, maxAddrs int) ([]netip.Addr, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, fmt.Errorf("empty VIP CIDR")
	}
	if !strings.Contains(s, "/") {
		addr, err := netip.ParseAddr(s)
		if err != nil {
			return nil, fmt.Errorf("invalid VIP address %q: %w", raw, err)
		}
		return []netip.Addr{addr.Unmap()}, nil
	}

	prefix, err := netip.ParsePrefix(s)
	if err != nil {
		return nil, fmt.Errorf("invalid VIP CIDR %q: %w", raw, err)
	}
	prefix = prefix.Masked()
	hostBits := prefix.Addr().BitLen() - prefix.Bits()
	if hostBits > 16 {
		return nil, fmt.Errorf("VIP CIDR %q is too large (max %d addresses)", raw, maxAddrs)
	}
	total := 1 << hostBits
	skipNetBroadcast := prefix.Addr().Is4() && prefix.Bits() < 31
	usable := total
	if skipNetBroadcast {
		usable = total - 2
	}
	if usable <= 0 {
		return nil, fmt.Errorf("VIP CIDR %q has no usable addresses", raw)
	}
	if maxAddrs > 0 && usable > maxAddrs {
		return nil, fmt.Errorf("VIP CIDR %q expands to %d addresses (max %d)", raw, usable, maxAddrs)
	}

	out := make([]netip.Addr, 0, usable)
	addr := prefix.Addr()
	for i := 0; i < total; i++ {
		if !skipNetBroadcast || (i != 0 && i != total-1) {
			out = append(out, addr)
		}
		addr = addr.Next()
	}
	return out, nil
}

// BucketShard deterministically maps a bucket name to a shard index in [0, numShards).
func BucketShard(bucket string, numShards int) int {
	if numShards <= 1 {
		return 0
	}
	sum := sha256.Sum256([]byte(strings.ToLower(strings.TrimSpace(bucket))))
	val := binary.BigEndian.Uint64(sum[:8])
	return int(val % uint64(numShards))
}

// selectShuffleAddrs uses Rendezvous (Highest Random Weight) hashing with SHA-256
// to pick up to count distinct addresses deterministically for the given key.
func selectShuffleAddrs(pool []netip.Addr, key string, count int) []netip.Addr {
	if count >= len(pool) {
		count = len(pool)
	}
	type scored struct {
		addr  netip.Addr
		score [32]byte
	}
	items := make([]scored, len(pool))
	normKey := strings.ToLower(strings.TrimSpace(key))
	for i, addr := range pool {
		items[i] = scored{
			addr:  addr,
			score: sha256.Sum256([]byte(normKey + "|" + addr.String())),
		}
	}
	sort.Slice(items, func(i, j int) bool {
		if cmp := bytes.Compare(items[i].score[:], items[j].score[:]); cmp != 0 {
			return cmp > 0 // descending HRW score
		}
		return items[i].addr.Compare(items[j].addr) < 0
	})
	out := make([]netip.Addr, count)
	for i := 0; i < count; i++ {
		out[i] = items[i].addr
	}
	return out
}

func containsAddr(list []netip.Addr, target netip.Addr) bool {
	for _, a := range list {
		if a == target {
			return true
		}
	}
	return false
}
