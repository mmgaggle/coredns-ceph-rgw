# coredns-ceph-rgw (`cephrgw`)

A CoreDNS plugin for Ceph RGW multisite realms that steers virtual-hosted S3 bucket DNS queries (`<bucket>.s3.ceph.example.com`) via **CNAME** records to the zonegroup FQDN (`s3.<zg-name>.ceph.example.com`) that hosts the bucket in the realm.

## How It Works

```text
Client DNS query: photos.s3.ceph.example.com (A / AAAA / CNAME / HTTPS)
        │
        ▼
  CoreDNS (cephrgw)
        ├── 1. Lookup bucket "photos" in hybrid store:
        │      - Fast path: in-memory map kept fresh via incremental RGW mdlog tailing
        │        (GET /admin/log?type=metadata) + periodic reconciliation sync
        │      - Cache miss: singleflight on-demand GET /admin/bucket?bucket=photos&stats=false
        │      - Positive/negative TTL cache protects RGW on misses
        ├── 2. Map bucket's zonegroup ID -> zonegroup FQDN:
        │      1. Explicit Corefile override (`zonegroup <name|api_name|id> <fqdn>`)
        │      2. Template (`zonegroup_template s3.{zonegroup}.ceph.example.com`)
        │      3. Realm period auto-discovery (`GET /admin/realm/period`, excluding `global_fqdn`)
        └── 3. Reply with authoritative CNAME:
               photos.s3.ceph.example.com. 30 IN CNAME s3.us-east.ceph.example.com.
```

Because DNS CNAME resolution preserves the client's original HTTP `Host: photos.s3.ceph.example.com` header, the target zonegroup's RGW gateways receive the request directly for that bucket. Configure each zonegroup in your realm to accept both its own zonegroup hostname (`s3.<zg-name>.ceph.example.com`) and the global FQDN (`s3.ceph.example.com`) in its `hostnames` list.

### Key Features

- **Direct zonegroup CNAME steering**: `<bucket>.<global_fqdn>` -> `<zonegroup_fqdn>.` (including dotted bucket names like `my.logs.bucket.s3.ceph.example.com`).
- **Shuffle-sharded multi-A/AAAA ECMP fanout**: supports deterministic `{shard}` bucketing (`s{shard}.s3.{zonegroup}.ceph.example.com`) and optional per-zonegroup VIP pools (`zonegroup_vip_pool` + `vips_per_bucket`) using Rendezvous (HRW) hashing to inline multiple distinct A/AAAA VIPs per bucket/shard—enabling direct-to-RGW ECMP with zero HAProxy buffering and combinatorial blast-radius isolation.
- **Incremental `mdlog` tailing**: every CoreDNS instance passively tails `GET /admin/log?type=metadata` across all mdlog shards (auto-discovering the realm's metadata master zone endpoints from the active period, or using explicit `mdlog_endpoint` overrides) for near-real-time bucket create/delete updates with zero RADOS watch/notify blast radius on RGW.
- **Hybrid fallback & reconciliation**: combines `mdlog` tailing with periodic paginated reconciliation (`GET /admin/bucket?stats=true`) and singleflight on-demand lookups (`GET /admin/bucket?bucket=<name>&stats=false`) with positive/negative TTL caching.
- **Flexible zonegroup FQDN mapping**: supports FQDN templates (`{zonegroup}`, `{api_name}`, `{id}`), explicit per-zonegroup overrides, and automatic discovery from the active RGW realm period (`GET /admin/realm/period`).
- **Unknown bucket & apex handling**: defaults to steering unknown buckets (supporting virtual-hosted `CreateBucket`) and bare apex queries (`s3.ceph.example.com`) to the realm's `master` (or configured default) zonegroup, with options for `nxdomain` or `fallthrough`.
- **HA RGW Admin Ops client**: pure-Go AWS SigV4 signing with round-robin selection and automatic failover across multiple RGW endpoints, custom CA bundles, and Prometheus metrics.

## Ceph RGW Prerequisites

1. **Create a read-only RGW admin user** with capabilities for reading buckets and realm/zone configuration:

   ```bash
   radosgw-admin user create \
     --uid=coredns-ceph \
     --display-name="CoreDNS Ceph RGW Steering" \
     --caps="buckets=read;zone=read;metadata=read;mdlog=read"
   ```

   Export the generated credentials as `RGW_ACCESS_KEY` and `RGW_SECRET_KEY` (or supply them in the Corefile).

2. **Configure zonegroup hostnames** so RGW accepts both the global FQDN and each zonegroup's FQDN:

   ```bash
   radosgw-admin zonegroup modify \
     --rgw-zonegroup=us-east \
     --hostnames=s3.ceph.example.com,s3.us-east.ceph.example.com

   radosgw-admin zonegroup modify \
     --rgw-zonegroup=eu-west \
     --hostnames=s3.ceph.example.com,s3.eu-west.ceph.example.com

   radosgw-admin period update --commit
   ```

## Corefile Configuration

```corefile
s3.ceph.example.com:53 {
    ready
    health :8080
    prometheus :9153
    log
    errors

    cephrgw s3.ceph.example.com {
        zonegroup_template s3.{zonegroup}.ceph.example.com

        # Optional explicit per-zonegroup FQDN overrides (name, api_name, or UUID)
        zonegroup us-east s3.us-east.ceph.example.com

        endpoint https://rgw-1.ceph.example.com:443 https://rgw-2.ceph.example.com:443
        admin_path /admin
        access_key {$RGW_ACCESS_KEY}
        secret_key {$RGW_SECRET_KEY}
        region us-east-1

        default_zonegroup master
        unknown_bucket default
        apex default

        period_autodiscover true
        period_refresh 5m
        mdlog_autodiscover_master true
        mdlog_interval 5s
        mdlog_concurrency 8
        mdlog_max_entries 100
        sync_interval 5m
        sync_page_size 1000
        cache_ttl 60s
        negative_cache_ttl 10s
        lookup_timeout 3s
        ttl 30

        fallthrough
    }
}
```

### Directives

| Directive | Default | Description |
|---|---|---|
| `global_fqdn <fqdn>` | *(required)* | Global S3 FQDN (can also be passed inline after `cephrgw`). |
| `zonegroup_template <tpl>` | `""` | Zonegroup FQDN template supporting `{zonegroup}`, `{api_name}`, `{id}`, and `{shard}`. |
| `shuffle_shards <int>` | `0` (`16` if `{shard}` used) | Number of deterministic bucket shards when `{shard}` is present in `zonegroup_template`. |
| `zonegroup_vip_pool <zg> <cidr...>` | *(none)* | Dual-stack VIP CIDR(s) or IP(s) for a zonegroup; enables inlining shuffle-sharded A/AAAA records after CNAME answers and direct A/AAAA serving for zonegroup/shard FQDNs. Repeatable. |
| `vips_per_bucket <int>` | `4` | Number of deterministic shuffle-sharded A/AAAA VIPs returned per shard/zonegroup from a VIP pool. |
| `zonegroup <key> <fqdn>` | *(none)* | Explicit override mapping a zonegroup name, `api_name`, or UUID to an FQDN. Repeatable. |
| `endpoint <url> [url...]` | *(required)* | One or more Ceph RGW Admin Ops API base URLs (`http://` or `https://`). Repeatable. |
| `admin_path <path>` | `/admin` | Ceph RGW Admin Ops entry point path. |
| `access_key <key>` | *(required)* | RGW admin user access key (supports CoreDNS env substitution `{$VAR}`). |
| `secret_key <secret>` | *(required)* | RGW admin user secret key. |
| `region <region>` | `us-east-1` | AWS SigV4 signing region. |
| `tls_ca_file <path>` | `""` | PEM-encoded CA bundle for verifying RGW TLS certificates. |
| `tls_insecure_skip_verify [bool]` | `false` | Skip TLS certificate verification for RGW endpoints. |
| `default_zonegroup <zg>` | `master` | Fallback zonegroup (`master`, zonegroup name, `api_name`, or UUID). |
| `unknown_bucket <policy>` | `default` | Action for buckets not found in RGW: `default`, `nxdomain`, or `fallthrough`. |
| `apex <policy>` | `default` | Action for bare `global_fqdn` queries: `default` or `fallthrough`. (`SOA`/`NS`/`DS` always pass through.) |
| `period_autodiscover [bool]` | `true` | Auto-discover zonegroup FQDNs from RGW period `hostnames` / `endpoints` (excluding `global_fqdn`). |
| `period_refresh <duration>` | `5m` | Background realm period refresh interval (`0` disables). |
| `mdlog_endpoint <url> [url...]` | *(auto/primary)* | Optional explicit RGW endpoint(s) for `/admin/log?type=metadata` tailing. Repeatable. |
| `mdlog_autodiscover_master [bool]` | `true` | Auto-discover the realm's metadata master zone endpoints from `period` when `mdlog_endpoint` is unset. |
| `mdlog_interval <duration>` | `5s` | Incremental RGW `mdlog` poll interval (`0` disables mdlog tailing). |
| `mdlog_concurrency <int>` | `8` | Max concurrent shard/bucket requests during mdlog polling. |
| `mdlog_max_entries <int>` | `100` | Page size (`max-entries`) per mdlog shard list request. |
| `sync_interval <duration>` | `5m` | Background full reconciliation bucket sync interval (`0` disables). |
| `sync_page_size <int>` | `1000` | Page size (`max-entries`) for paginated `GET /admin/bucket` syncs. |
| `cache_ttl <duration>` | `60s` | Positive cache TTL for on-demand bucket lookups. |
| `negative_cache_ttl <duration>` | `10s` | Negative cache TTL for non-existent buckets (`NoSuchBucket` / 404). |
| `lookup_timeout <duration>` | `3s` | Timeout for on-demand RGW Admin Ops lookups. |
| `ttl <seconds>` | `30` | DNS TTL on synthesized CNAME records. |
| `fallthrough [zones...]` | *(disabled)* | Pass unhandled queries to the next CoreDNS plugin. |

## Building & Running

### Option 1: Build directly from this repository

```bash
# Using local Go toolchain
make test
make build
./coredns -conf examples/Corefile

# Or using Podman/Docker with the Go builder image
make container-test
make container-build
```

### Option 2: Container image

```bash
make image
podman run --rm -p 1053:53/udp -p 1053:53/tcp \
  -e RGW_ACCESS_KEY=... -e RGW_SECRET_KEY=... \
  -v ./examples/Corefile:/Corefile:ro,Z \
  coredns-ceph-rgw:latest -conf /Corefile
```

### Option 3: Compile into an upstream CoreDNS tree (`plugin.cfg`)

Add the following line to CoreDNS's `plugin.cfg` right before `file:file`:

```text
cephrgw:github.com/mmgaggle/coredns-ceph-rgw
```

Then regenerate and build CoreDNS:

```bash
go generate
go mod tidy
go build
```

## Prometheus Metrics

All metrics are exported under the standard CoreDNS Prometheus namespace (`coredns_cephrgw_*`):

- `coredns_cephrgw_requests_total{result, zonegroup}`
- `coredns_cephrgw_cache_lookups_total{source}` (`sync`, `ondemand_positive`, `ondemand_negative`, `miss`)
- `coredns_cephrgw_rgw_requests_total{operation, status}`
- `coredns_cephrgw_buckets_synced`
- `coredns_cephrgw_zonegroups_known`
- `coredns_cephrgw_last_sync_timestamp_seconds`
- `coredns_cephrgw_last_period_refresh_timestamp_seconds`
- `coredns_cephrgw_mdlog_events_total{action}` (`upsert`, `delete`, `error`)
- `coredns_cephrgw_mdlog_shards`
- `coredns_cephrgw_last_mdlog_poll_timestamp_seconds`
