package cephrgw

import (
	"github.com/coredns/coredns/plugin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	requestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: plugin.Namespace,
		Subsystem: PluginName,
		Name:      "requests_total",
		Help:      "Total number of DNS requests handled by the cephrgw plugin.",
	}, []string{"result", "zonegroup"})

	cacheLookupsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: plugin.Namespace,
		Subsystem: PluginName,
		Name:      "cache_lookups_total",
		Help:      "Total number of bucket cache lookups by source.",
	}, []string{"source"})

	rgwRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: plugin.Namespace,
		Subsystem: PluginName,
		Name:      "rgw_requests_total",
		Help:      "Total number of HTTP requests sent to Ceph RGW Admin Ops API.",
	}, []string{"operation", "status"})

	bucketsSynced = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: plugin.Namespace,
		Subsystem: PluginName,
		Name:      "buckets_synced",
		Help:      "Number of buckets loaded in the most recent background sync.",
	})

	zonegroupsKnown = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: plugin.Namespace,
		Subsystem: PluginName,
		Name:      "zonegroups_known",
		Help:      "Number of zonegroups discovered from the active realm period.",
	})

	lastSyncTimestamp = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: plugin.Namespace,
		Subsystem: PluginName,
		Name:      "last_sync_timestamp_seconds",
		Help:      "Unix timestamp of the last successful bucket sync.",
	})

	lastPeriodRefreshTimestamp = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: plugin.Namespace,
		Subsystem: PluginName,
		Name:      "last_period_refresh_timestamp_seconds",
		Help:      "Unix timestamp of the last successful realm period refresh.",
	})

	mdlogEventsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: plugin.Namespace,
		Subsystem: PluginName,
		Name:      "mdlog_events_total",
		Help:      "Total number of bucket metadata events applied from RGW mdlog tailing.",
	}, []string{"action"})

	mdlogShardsGauge = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: plugin.Namespace,
		Subsystem: PluginName,
		Name:      "mdlog_shards",
		Help:      "Number of RGW mdlog shards being tailed.",
	})

	lastMDLogPollTimestamp = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: plugin.Namespace,
		Subsystem: PluginName,
		Name:      "last_mdlog_poll_timestamp_seconds",
		Help:      "Unix timestamp of the last successful RGW mdlog poll cycle.",
	})
)
