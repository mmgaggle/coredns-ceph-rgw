package cephrgw

import (
	"context"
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

	targetFQDN, zgLabel, found, err := p.Store.ResolveBucket(ctx, bucket)
	if err != nil {
		log.Warningf("failed resolving bucket %q: %v", bucket, err)
		requestsTotal.WithLabelValues("error", zgLabel).Inc()
		return dns.RcodeServerFailure, err
	}

	if found {
		if targetFQDN == qname {
			log.Warningf("refusing self-referential CNAME for %q -> %q", qname, targetFQDN)
			requestsTotal.WithLabelValues("error", zgLabel).Inc()
			return dns.RcodeServerFailure, nil
		}
		requestsTotal.WithLabelValues("hit", zgLabel).Inc()
		return p.writeCNAME(w, r, state.QName(), targetFQDN)
	}

	// 3. Bucket not found in RGW: apply unknown_bucket policy.
	return p.serveUnknownBucket(ctx, w, r, state)
}

func (p *CephRGW) serveApex(ctx context.Context, w dns.ResponseWriter, r *dns.Msg, state request.Request) (int, error) {
	if p.Cfg.ApexPolicy == ApexFallthrough {
		requestsTotal.WithLabelValues("fallthrough", "apex").Inc()
		return plugin.NextOrFailure(p.Name(), p.Next, ctx, w, r)
	}

	targetFQDN, zgLabel, ok := p.Store.ResolveDefaultFQDN()
	if !ok {
		log.Warningf("apex query for %q failed: no default zonegroup FQDN available", state.Name())
		requestsTotal.WithLabelValues("error", "apex").Inc()
		return dns.RcodeServerFailure, nil
	}
	if targetFQDN == strings.ToLower(state.Name()) {
		log.Warningf("refusing self-referential apex CNAME for %q", state.Name())
		requestsTotal.WithLabelValues("error", "apex").Inc()
		return dns.RcodeServerFailure, nil
	}

	requestsTotal.WithLabelValues("apex", zgLabel).Inc()
	return p.writeCNAME(w, r, state.QName(), targetFQDN)
}

func (p *CephRGW) serveUnknownBucket(ctx context.Context, w dns.ResponseWriter, r *dns.Msg, state request.Request) (int, error) {
	switch p.Cfg.UnknownBucketPolicy {
	case UnknownBucketDefault:
		targetFQDN, zgLabel, ok := p.Store.ResolveDefaultFQDN()
		if !ok {
			log.Warningf("unknown bucket query %q failed: no default zonegroup FQDN available", state.Name())
			requestsTotal.WithLabelValues("error", "default").Inc()
			return dns.RcodeServerFailure, nil
		}
		if targetFQDN == strings.ToLower(state.Name()) {
			log.Warningf("refusing self-referential default CNAME for %q", state.Name())
			requestsTotal.WithLabelValues("error", "default").Inc()
			return dns.RcodeServerFailure, nil
		}
		requestsTotal.WithLabelValues("default", zgLabel).Inc()
		return p.writeCNAME(w, r, state.QName(), targetFQDN)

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

func (p *CephRGW) writeCNAME(w dns.ResponseWriter, r *dns.Msg, qname, targetFQDN string) (int, error) {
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
	if err := w.WriteMsg(m); err != nil {
		return dns.RcodeServerFailure, err
	}
	return dns.RcodeSuccess, nil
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
