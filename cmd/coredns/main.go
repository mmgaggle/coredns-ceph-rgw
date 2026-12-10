package main

import (
	"slices"

	"github.com/coredns/coredns/core/dnsserver"
	_ "github.com/coredns/coredns/core/plugin"
	"github.com/coredns/coredns/coremain"

	cephrgw "github.com/mmgaggle/coredns-ceph-rgw"
)

func init() {
	// Register cephrgw in the CoreDNS plugin execution order right before "file"
	// so upstream plugins (log, errors, metrics, cache, acl, rewrite) run before it,
	// and authoritative/forwarding plugins (file, auto, forward) can serve fallthrough queries.
	if slices.Contains(dnsserver.Directives, cephrgw.PluginName) {
		return
	}
	if idx := slices.Index(dnsserver.Directives, "file"); idx >= 0 {
		dnsserver.Directives = slices.Insert(dnsserver.Directives, idx, cephrgw.PluginName)
	} else {
		dnsserver.Directives = append(dnsserver.Directives, cephrgw.PluginName)
	}
}

func main() {
	coremain.Run()
}
