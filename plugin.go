package cephrgw

import (
	"context"
	"net"
	"strings"

	"github.com/coredns/coredns/plugin"
	"github.com/coredns/coredns/request"
	"github.com/miekg/dns"
)

// CephRGW is a CoreDNS plugin that steers virtual-hosted S3 bucket DNS queries
// (<bucket>.<global_fqdn>) via CNAME to the zonegroup FQDN hosting the bucket in a Ceph RGW realm.
type CephRGW struct {
	Next  plugin.Handler
	Cfg   Config
	Store *BucketStore
}

// Name implements the CoreDNS plugin.Handler interface.
func (p *CephRGW) Name() string {
	return PluginName
}

// Ready implements the CoreDNS ready.Readiness interface.
func (p *CephRGW) Ready() bool {
	if p.Store == nil {
		return false
	}
	return p.Store.Ready()
}

// ServeDNS implements the CoreDNS plugin.Handler interface.
func (p *CephRGW) ServeDNS(ctx context.Context, w dns.ResponseWriter, r *dns.Msg) (int, error) {
	state := request.Request{W: w, Req: r}

	if state.QClass() != dns.ClassINET {
		return plugin.NextOrFailure(p.Name(), p.Next, ctx, w, r)
	}

	qname := strings.ToLower(state.Name())
	qtype := state.QType()

	// 1. Bare global FQDN (apex), e.g., s3.ceph.example.com.
	if qname == p.Cfg.GlobalFQDN {
		// Allow SOA/NS/DS queries at the apex to pass to other plugins (e.g. file/auto/upstream).
		if qtype == dns.TypeSOA || qtype == dns.TypeNS || qtype == dns.TypeDS {
			return plugin.NextOrFailure(p.Name(), p.Next, ctx, w, r)
		}
		return p.serveApex(ctx, w, r, state)
	}

	// 2. Bucket subdomain query: <bucket>.<global_fqdn>
	suffix := "." + p.Cfg.GlobalFQDN
	if !strings.HasSuffix(qname, suffix) {
		// 2b. Direct query for a zonegroup or shuffle-shard FQDN backed by a VIP pool.
		if pool, zgLabel, ok := p.Store.MatchZonegroupVIPPool(qname); ok {
			return p.serveDirectVIPs(w, r, state.QName(), qname, qtype, pool, zgLabel)
		}
		return plugin.NextOrFailure(p.Name(), p.Next, ctx, w, r)
	}

	bucket := strings.TrimSuffix(qname, suffix)
	if bucket == "" {
		return plugin.NextOrFailure(p.Name(), p.Next, ctx, w, r)
	}

	// Non-delegated subdomain DS queries return NODATA per RFC 4035.
	if qtype == dns.TypeDS {
		return p.writeNODATA(w, r)
	}

	res, found, err := p.Store.ResolveBucketDetail(ctx, bucket)
	if err != nil {
		log.Warningf("failed resolving bucket %q: %v", bucket, err)
		requestsTotal.WithLabelValues("error", res.Zonegroup).Inc()
		return dns.RcodeServerFailure, err
	}

	if found {
		if res.TargetFQDN == qname {
			log.Warningf("refusing self-referential CNAME for %q -> %q", qname, res.TargetFQDN)
			requestsTotal.WithLabelValues("error", res.Zonegroup).Inc()
			return dns.RcodeServerFailure, nil
		}
		requestsTotal.WithLabelValues("hit", res.Zonegroup).Inc()
		return p.writeCNAMEWithVIPs(w, r, state.QName(), qtype, res.TargetFQDN, res.VIPPool)
	}

	// 3. Bucket not found in RGW: apply unknown_bucket policy.
	return p.serveUnknownBucket(ctx, w, r, state, bucket)
}

func (p *CephRGW) serveApex(ctx context.Context, w dns.ResponseWriter, r *dns.Msg, state request.Request) (int, error) {
	if p.Cfg.ApexPolicy == ApexFallthrough {
		requestsTotal.WithLabelValues("fallthrough", "apex").Inc()
		return plugin.NextOrFailure(p.Name(), p.Next, ctx, w, r)
	}

	res, ok := p.Store.ResolveDefaultDetail("")
	if !ok {
		log.Warningf("apex query for %q failed: no default zonegroup FQDN available", state.Name())
		requestsTotal.WithLabelValues("error", "apex").Inc()
		return dns.RcodeServerFailure, nil
	}
	if res.TargetFQDN == strings.ToLower(state.Name()) {
		log.Warningf("refusing self-referential apex CNAME for %q", state.Name())
		requestsTotal.WithLabelValues("error", "apex").Inc()
		return dns.RcodeServerFailure, nil
	}

	requestsTotal.WithLabelValues("apex", res.Zonegroup).Inc()
	return p.writeCNAMEWithVIPs(w, r, state.QName(), state.QType(), res.TargetFQDN, res.VIPPool)
}

func (p *CephRGW) serveUnknownBucket(ctx context.Context, w dns.ResponseWriter, r *dns.Msg, state request.Request, bucket string) (int, error) {
	switch p.Cfg.UnknownBucketPolicy {
	case UnknownBucketDefault:
		res, ok := p.Store.ResolveDefaultDetail(bucket)
		if !ok {
			log.Warningf("unknown bucket query %q failed: no default zonegroup FQDN available", state.Name())
			requestsTotal.WithLabelValues("error", "default").Inc()
			return dns.RcodeServerFailure, nil
		}
		if res.TargetFQDN == strings.ToLower(state.Name()) {
			log.Warningf("refusing self-referential default CNAME for %q", state.Name())
			requestsTotal.WithLabelValues("error", "default").Inc()
			return dns.RcodeServerFailure, nil
		}
		requestsTotal.WithLabelValues("default", res.Zonegroup).Inc()
		return p.writeCNAMEWithVIPs(w, r, state.QName(), state.QType(), res.TargetFQDN, res.VIPPool)

	case UnknownBucketNXDOMAIN:
		requestsTotal.WithLabelValues("nxdomain", "none").Inc()
		return p.writeNXDOMAIN(w, r)

	case UnknownBucketFallthrough:
		requestsTotal.WithLabelValues("fallthrough", "none").Inc()
		if p.Cfg.Fall.Through(state.Name()) || p.Next != nil {
			return plugin.NextOrFailure(p.Name(), p.Next, ctx, w, r)
		}
		return p.writeNXDOMAIN(w, r)

	default:
		requestsTotal.WithLabelValues("error", "none").Inc()
		return dns.RcodeServerFailure, nil
	}
}

func (p *CephRGW) serveDirectVIPs(w dns.ResponseWriter, r *dns.Msg, origQName, normQName string, qtype uint16, pool *VIPPool, zgLabel string) (int, error) {
	if qtype == dns.TypeDS {
		return p.writeNODATA(w, r)
	}
	m := new(dns.Msg)
	m.SetReply(r)
	m.Authoritative = true

	m.Answer = append(m.Answer, p.buildVIPRecords(origQName, normQName, qtype, pool)...)
	requestsTotal.WithLabelValues("vip_direct", zgLabel).Inc()
	if err := w.WriteMsg(m); err != nil {
		return dns.RcodeServerFailure, err
	}
	return dns.RcodeSuccess, nil
}

func (p *CephRGW) writeCNAMEWithVIPs(w dns.ResponseWriter, r *dns.Msg, qname string, qtype uint16, targetFQDN string, pool *VIPPool) (int, error) {
	m := new(dns.Msg)
	m.SetReply(r)
	m.Authoritative = true
	m.Answer = []dns.RR{
		&dns.CNAME{
			Hdr: dns.RR_Header{
				Name:   qname,
				Rrtype: dns.TypeCNAME,
				Class:  dns.ClassINET,
				Ttl:    p.Cfg.TTL,
			},
			Target: targetFQDN,
		},
	}
	if pool != nil {
		m.Answer = append(m.Answer, p.buildVIPRecords(targetFQDN, targetFQDN, qtype, pool)...)
	}
	if err := w.WriteMsg(m); err != nil {
		return dns.RcodeServerFailure, err
	}
	return dns.RcodeSuccess, nil
}

func (p *CephRGW) buildVIPRecords(owner, hashKey string, qtype uint16, pool *VIPPool) []dns.RR {
	if pool == nil {
		return nil
	}
	var records []dns.RR
	switch qtype {
	case dns.TypeA:
		for _, ip := range pool.SelectIPv4(hashKey, p.Cfg.VIPsPerBucket) {
			records = append(records, &dns.A{
				Hdr: dns.RR_Header{Name: owner, Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: p.Cfg.TTL},
				A:   net.IP(ip.AsSlice()),
			})
		}
	case dns.TypeAAAA:
		for _, ip := range pool.SelectIPv6(hashKey, p.Cfg.VIPsPerBucket) {
			records = append(records, &dns.AAAA{
				Hdr:  dns.RR_Header{Name: owner, Rrtype: dns.TypeAAAA, Class: dns.ClassINET, Ttl: p.Cfg.TTL},
				AAAA: net.IP(ip.AsSlice()),
			})
		}
	}
	return records
}

func (p *CephRGW) writeNXDOMAIN(w dns.ResponseWriter, r *dns.Msg) (int, error) {
	m := new(dns.Msg)
	m.SetRcode(r, dns.RcodeNameError)
	m.Authoritative = true
	if err := w.WriteMsg(m); err != nil {
		return dns.RcodeServerFailure, err
	}
	return dns.RcodeNameError, nil
}

func (p *CephRGW) writeNODATA(w dns.ResponseWriter, r *dns.Msg) (int, error) {
	m := new(dns.Msg)
	m.SetReply(r)
	m.Authoritative = true
	if err := w.WriteMsg(m); err != nil {
		return dns.RcodeServerFailure, err
	}
	return dns.RcodeSuccess, nil
}
