package cephrgw

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeRGWClient struct {
	mu           sync.Mutex
	period       *Period
	periodErr    error
	buckets      map[string]string
	listErr      error
	getBucketErr error
	getDelay     time.Duration

	mdlogPeriod       string
	mdlogShards       int
	mdlogShardEntries map[int][]MDLogEntry

	periodCalls atomic.Int32
	bucketCalls atomic.Int32
	listCalls   atomic.Int32
}

func (f *fakeRGWClient) GetPeriod(ctx context.Context) (*Period, error) {
	f.periodCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.periodErr != nil {
		return nil, f.periodErr
	}
	return f.period, nil
}

func (f *fakeRGWClient) GetBucket(ctx context.Context, bucket string) (*BucketInfo, error) {
	f.bucketCalls.Add(1)
	f.mu.Lock()
	delay := f.getDelay
	err := f.getBucketErr
	zg, ok := f.buckets[bucket]
	f.mu.Unlock()

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrBucketNotFound
	}
	return &BucketInfo{Bucket: bucket, Zonegroup: zg}, nil
}

func (f *fakeRGWClient) ListBuckets(ctx context.Context, pageSize int) ([]BucketInfo, error) {
	f.listCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, f.listErr
	}
	res := make([]BucketInfo, 0, len(f.buckets))
	for b, zg := range f.buckets {
		res = append(res, BucketInfo{Bucket: b, Zonegroup: zg})
	}
	return res, nil
}

func (f *fakeRGWClient) GetMDLogInfo(ctx context.Context) (*MDLogInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := f.mdlogPeriod
	if p == "" && f.period != nil {
		p = f.period.ID
	}
	return &MDLogInfo{
		NumObjects: f.mdlogShards,
		Period:     p,
	}, nil
}

func (f *fakeRGWClient) GetMDLogShardInfo(ctx context.Context, shard int, period string) (*MDLogShardInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	entries := f.mdlogShardEntries[shard]
	marker := ""
	if len(entries) > 0 {
		marker = entries[len(entries)-1].ID
	}
	return &MDLogShardInfo{Marker: marker}, nil
}

func (f *fakeRGWClient) ListMDLogEntries(ctx context.Context, shard int, period, marker string, maxEntries int) (*MDLogListResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	entries := f.mdlogShardEntries[shard]
	start := 0
	if marker != "" {
		found := false
		for i, e := range entries {
			if e.ID == marker {
				start = i + 1
				found = true
				break
			}
		}
		if !found {
			start = len(entries)
		}
	}
	if start >= len(entries) {
		return &MDLogListResult{Marker: marker, Truncated: false}, nil
	}
	end := start + maxEntries
	truncated := false
	if end < len(entries) {
		truncated = true
	} else {
		end = len(entries)
	}
	batch := append([]MDLogEntry(nil), entries[start:end]...)
	return &MDLogListResult{
		Marker:    batch[len(batch)-1].ID,
		Truncated: truncated,
		Entries:   batch,
	}, nil
}

func samplePeriod() *Period {
	return &Period{
		ID:              "p1",
		Epoch:           1,
		MasterZonegroup: "zg-us-uuid",
		PeriodMap: PeriodMap{
			ID: "p1",
			Zonegroups: []Zonegroup{
				{
					ID:        "zg-us-uuid",
					Name:      "us-east",
					APIName:   "us-east-1",
					IsMaster:  true,
					Hostnames: []string{"s3.ceph.example.com", "s3.us-east.ceph.example.com"},
					Endpoints: []string{"https://10.0.0.1:443"},
				},
				{
					ID:        "zg-eu-uuid",
					Name:      "eu-west",
					APIName:   "eu-west-1",
					IsMaster:  false,
					Hostnames: []string{"s3.ceph.example.com"},
					Endpoints: []string{"https://s3.eu-west-ep.ceph.example.com:443"},
				},
				{
					ID:        "zg-ap-uuid",
					Name:      "ap-south",
					APIName:   "ap-south-1",
					IsMaster:  false,
					Hostnames: nil,
					Endpoints: []string{"https://10.0.0.3:443"},
				},
			},
		},
	}
}

func TestZonegroupFQDNResolutionPrecedence(t *testing.T) {
	cfg := DefaultConfig()
	cfg.GlobalFQDN = "s3.ceph.example.com"
	cfg.ZonegroupTemplate = "s3.{zonegroup}.ceph.example.com"
	cfg.ZonegroupOverrides = map[string]string{
		"eu-west": "custom-eu.ceph.example.com",
	}
	cfg.Endpoints = []string{"https://rgw.local"}
	cfg.AccessKey = "k"
	cfg.SecretKey = "s"
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatalf("validate: %v", err)
	}

	p := samplePeriod()
	usZG := &p.PeriodMap.Zonegroups[0]
	euZG := &p.PeriodMap.Zonegroups[1]

	// 1. Explicit override wins over template and period.
	if got, ok := cfg.resolveZonegroupFQDN(euZG, euZG.ID, "b1"); !ok || got != "custom-eu.ceph.example.com." {
		t.Fatalf("eu override = (%q, %v), want custom-eu.ceph.example.com.", got, ok)
	}

	// 2. Template wins over period auto-discovery when no override exists.
	if got, ok := cfg.resolveZonegroupFQDN(usZG, usZG.ID, "b1"); !ok || got != "s3.us-east.ceph.example.com." {
		t.Fatalf("us template = (%q, %v), want s3.us-east.ceph.example.com.", got, ok)
	}

	// 3. Period auto-discovery when template is empty: skips global_fqdn and falls back to endpoint hostname.
	cfg.ZonegroupTemplate = ""
	cfg.ZonegroupOverrides = map[string]string{}

	if got, ok := cfg.resolveZonegroupFQDN(usZG, usZG.ID, "b1"); !ok || got != "s3.us-east.ceph.example.com." {
		t.Fatalf("us autodiscover = (%q, %v), want s3.us-east.ceph.example.com.", got, ok)
	}
	if got, ok := cfg.resolveZonegroupFQDN(euZG, euZG.ID, "b1"); !ok || got != "s3.eu-west-ep.ceph.example.com." {
		t.Fatalf("eu endpoint autodiscover = (%q, %v), want s3.eu-west-ep.ceph.example.com.", got, ok)
	}
	// IP-only endpoint with no hostnames cannot produce a CNAME FQDN.
	apZG := &p.PeriodMap.Zonegroups[2]
	if got, ok := cfg.resolveZonegroupFQDN(apZG, apZG.ID, "b1"); ok {
		t.Fatalf("ap IP-only autodiscover = (%q, %v), expected false", got, ok)
	}
}

func TestBucketStoreHybridSyncAndOnDemandCache(t *testing.T) {
	cfg := DefaultConfig()
	cfg.GlobalFQDN = "s3.ceph.example.com"
	cfg.ZonegroupTemplate = "s3.{zonegroup}.ceph.example.com"
	cfg.Endpoints = []string{"https://rgw.local"}
	cfg.AccessKey = "k"
	cfg.SecretKey = "s"
	cfg.CacheTTL = 30 * time.Second
	cfg.NegativeCacheTTL = 10 * time.Second
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatalf("validate: %v", err)
	}

	fake := &fakeRGWClient{
		period: samplePeriod(),
		buckets: map[string]string{
			"synced-bucket": "zg-us-uuid",
		},
	}

	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	store := NewBucketStore(&cfg, fake)
	store.nowFunc = func() time.Time { return now }

	if store.Ready() {
		t.Fatalf("store should not be ready before period refresh when period_autodiscover=true")
	}
	if err := store.RefreshPeriod(context.Background()); err != nil {
		t.Fatalf("RefreshPeriod: %v", err)
	}
	if !store.Ready() {
		t.Fatalf("store should be ready after period refresh")
	}

	if err := store.SyncBuckets(context.Background()); err != nil {
		t.Fatalf("SyncBuckets: %v", err)
	}

	// Synced bucket resolves without hitting GetBucket.
	fqdn, zg, found, err := store.ResolveBucket(context.Background(), "synced-bucket")
	if err != nil || !found || fqdn != "s3.us-east.ceph.example.com." || zg != "us-east" {
		t.Fatalf("ResolveBucket(synced-bucket) = (%q, %q, %v, %v)", fqdn, zg, found, err)
	}
	if fake.bucketCalls.Load() != 0 {
		t.Fatalf("expected 0 on-demand calls for synced bucket, got %d", fake.bucketCalls.Load())
	}

	// Add a new bucket after sync -> cache miss triggers on-demand lookup and caches positively.
	fake.mu.Lock()
	fake.buckets["fresh-bucket"] = "zg-eu-uuid"
	fake.mu.Unlock()

	fqdn, zg, found, err = store.ResolveBucket(context.Background(), "fresh-bucket")
	if err != nil || !found || fqdn != "s3.eu-west.ceph.example.com." || zg != "eu-west" {
		t.Fatalf("ResolveBucket(fresh-bucket) = (%q, %q, %v, %v)", fqdn, zg, found, err)
	}
	if fake.bucketCalls.Load() != 1 {
		t.Fatalf("expected 1 on-demand call, got %d", fake.bucketCalls.Load())
	}

	// Second lookup within CacheTTL hits on-demand positive cache.
	now = now.Add(5 * time.Second)
	fqdn, _, found, err = store.ResolveBucket(context.Background(), "fresh-bucket")
	if err != nil || !found || fqdn != "s3.eu-west.ceph.example.com." {
		t.Fatalf("cached ResolveBucket(fresh-bucket) = (%q, %v, %v)", fqdn, found, err)
	}
	if fake.bucketCalls.Load() != 1 {
		t.Fatalf("expected cache hit (still 1 call), got %d", fake.bucketCalls.Load())
	}

	// Unknown bucket triggers lookup and caches negatively.
	_, _, found, err = store.ResolveBucket(context.Background(), "nonexistent")
	if err != nil || found {
		t.Fatalf("ResolveBucket(nonexistent) = (found=%v, err=%v), want (false, nil)", found, err)
	}
	if fake.bucketCalls.Load() != 2 {
		t.Fatalf("expected 2 on-demand calls, got %d", fake.bucketCalls.Load())
	}

	// Second lookup within NegativeCacheTTL does not hit RGW.
	now = now.Add(2 * time.Second)
	_, _, found, err = store.ResolveBucket(context.Background(), "nonexistent")
	if err != nil || found {
		t.Fatalf("negative cached ResolveBucket(nonexistent) = (found=%v, err=%v)", found, err)
	}
	if fake.bucketCalls.Load() != 2 {
		t.Fatalf("expected negative cache hit (still 2 calls), got %d", fake.bucketCalls.Load())
	}

	// If bucket is created and picked up by a newer background sync, it supersedes negative cache!
	fake.mu.Lock()
	fake.buckets["nonexistent"] = "zg-ap-uuid"
	fake.mu.Unlock()
	now = now.Add(1 * time.Second)
	if err := store.SyncBuckets(context.Background()); err != nil {
		t.Fatalf("second SyncBuckets: %v", err)
	}
	fqdn, zg, found, err = store.ResolveBucket(context.Background(), "nonexistent")
	if err != nil || !found || fqdn != "s3.ap-south.ceph.example.com." || zg != "ap-south" {
		t.Fatalf("post-sync ResolveBucket(nonexistent) = (%q, %q, %v, %v)", fqdn, zg, found, err)
	}
}

func TestBucketStoreSingleflightDeduplication(t *testing.T) {
	cfg := DefaultConfig()
	cfg.GlobalFQDN = "s3.ceph.example.com"
	cfg.ZonegroupTemplate = "s3.{zonegroup}.ceph.example.com"
	cfg.Endpoints = []string{"https://rgw.local"}
	cfg.AccessKey = "k"
	cfg.SecretKey = "s"
	_ = cfg.NormalizeAndValidate()

	fake := &fakeRGWClient{
		period:   samplePeriod(),
		buckets:  map[string]string{"hot-bucket": "zg-eu-uuid"},
		getDelay: 30 * time.Millisecond,
	}

	store := NewBucketStore(&cfg, fake)
	_ = store.RefreshPeriod(context.Background())

	const callers = 20
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fqdn, _, found, err := store.ResolveBucket(context.Background(), "hot-bucket")
			if err != nil {
				errs <- err
				return
			}
			if !found || fqdn != "s3.eu-west.ceph.example.com." {
				errs <- errors.New("unexpected result: " + fqdn)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent ResolveBucket failed: %v", err)
	}

	if got := fake.bucketCalls.Load(); got != 1 {
		t.Fatalf("singleflight expected 1 GetBucket call for %d concurrent callers, got %d", callers, got)
	}
}

func TestBucketStoreUnknownZonegroupRefreshesPeriod(t *testing.T) {
	cfg := DefaultConfig()
	cfg.GlobalFQDN = "s3.ceph.example.com"
	cfg.ZonegroupTemplate = "s3.{zonegroup}.ceph.example.com"
	cfg.Endpoints = []string{"https://rgw.local"}
	cfg.AccessKey = "k"
	cfg.SecretKey = "s"
	_ = cfg.NormalizeAndValidate()

	fake := &fakeRGWClient{
		period: samplePeriod(),
		buckets: map[string]string{
			"brand-new": "zg-new-uuid",
		},
	}

	store := NewBucketStore(&cfg, fake)
	_ = store.RefreshPeriod(context.Background())

	// Simulate a newly committed period containing zg-new-uuid.
	updated := samplePeriod()
	updated.Epoch = 2
	updated.PeriodMap.Zonegroups = append(updated.PeriodMap.Zonegroups, Zonegroup{
		ID:      "zg-new-uuid",
		Name:    "sa-east",
		APIName: "sa-east-1",
	})
	fake.mu.Lock()
	fake.period = updated
	fake.mu.Unlock()

	fqdn, zg, found, err := store.ResolveBucket(context.Background(), "brand-new")
	if err != nil || !found || fqdn != "s3.sa-east.ceph.example.com." || zg != "sa-east" {
		t.Fatalf("ResolveBucket(brand-new) = (%q, %q, %v, %v)", fqdn, zg, found, err)
	}
	if fake.periodCalls.Load() != 2 {
		t.Fatalf("expected 2 period calls (initial + unknown-zg refresh), got %d", fake.periodCalls.Load())
	}
}

func TestBucketStoreResolveDefaultAndLifecycle(t *testing.T) {
	cfg := DefaultConfig()
	cfg.GlobalFQDN = "s3.ceph.example.com"
	cfg.ZonegroupTemplate = "s3.{zonegroup}.ceph.example.com"
	cfg.Endpoints = []string{"https://rgw.local"}
	cfg.AccessKey = "k"
	cfg.SecretKey = "s"
	cfg.PeriodRefresh = 50 * time.Millisecond
	cfg.SyncInterval = 50 * time.Millisecond
	_ = cfg.NormalizeAndValidate()

	fake := &fakeRGWClient{
		period:  samplePeriod(),
		buckets: map[string]string{"b1": "zg-us-uuid"},
	}

	store := NewBucketStore(&cfg, fake)
	store.Start()
	defer store.Stop()

	fqdn, label, ok := store.ResolveDefaultFQDN()
	if !ok || fqdn != "s3.us-east.ceph.example.com." || label != "us-east" {
		t.Fatalf("ResolveDefaultFQDN(master) = (%q, %q, %v)", fqdn, label, ok)
	}

	cfg.DefaultZonegroup = "eu-west"
	fqdn, label, ok = store.ResolveDefaultFQDN()
	if !ok || fqdn != "s3.eu-west.ceph.example.com." || label != "eu-west" {
		t.Fatalf("ResolveDefaultFQDN(eu-west) = (%q, %q, %v)", fqdn, label, ok)
	}
}

func TestBucketStoreMDLogIncrementalUpsertAndDelete(t *testing.T) {
	cfg := DefaultConfig()
	cfg.GlobalFQDN = "s3.ceph.example.com"
	cfg.ZonegroupTemplate = "s3.{zonegroup}.ceph.example.com"
	cfg.Endpoints = []string{"https://rgw.local"}
	cfg.AccessKey = "k"
	cfg.SecretKey = "s"
	cfg.MDLogConcurrency = 2
	_ = cfg.NormalizeAndValidate()

	fake := &fakeRGWClient{
		period: samplePeriod(),
		buckets: map[string]string{
			"existing": "zg-us-uuid",
			"to-del":   "zg-eu-uuid",
		},
		mdlogShards: 2,
		mdlogShardEntries: map[int][]MDLogEntry{
			0: {{ID: "0001", Section: "bucket", Name: "existing"}},
			1: {},
		},
	}

	store := NewBucketStore(&cfg, fake)
	if err := store.RefreshPeriod(context.Background()); err != nil {
		t.Fatalf("RefreshPeriod: %v", err)
	}
	if err := store.InitMDLog(context.Background()); err != nil {
		t.Fatalf("InitMDLog: %v", err)
	}
	if err := store.SyncBuckets(context.Background()); err != nil {
		t.Fatalf("SyncBuckets: %v", err)
	}

	// Negative-cache "created-later" before it exists.
	_, _, found, err := store.ResolveBucket(context.Background(), "created-later")
	if err != nil || found {
		t.Fatalf("expected created-later not found initially")
	}
	callsBefore := fake.bucketCalls.Load()

	// Now create "created-later" (emitting both bucket and bucket.instance mdlog entries),
	// delete "to-del", and emit a non-bucket user entry.
	fake.mu.Lock()
	fake.buckets["created-later"] = "zg-eu-uuid"
	delete(fake.buckets, "to-del")
	fake.mdlogShardEntries[0] = append(fake.mdlogShardEntries[0],
		MDLogEntry{ID: "0002", Section: "bucket", Name: "created-later"},
		MDLogEntry{ID: "0003", Section: "bucket.instance", Name: "created-later:uuid.12.1"},
		MDLogEntry{ID: "0004", Section: "user", Name: "alice"},
	)
	fake.mdlogShardEntries[1] = append(fake.mdlogShardEntries[1],
		MDLogEntry{ID: "0001", Section: "bucket", Name: "to-del"},
	)
	fake.mu.Unlock()

	if err := store.PollMDLog(context.Background()); err != nil {
		t.Fatalf("PollMDLog: %v", err)
	}

	// Exactly 2 GetBucket calls (deduplicated "created-later" + "to-del", ignoring "user").
	if got := fake.bucketCalls.Load() - callsBefore; got != 2 {
		t.Fatalf("expected 2 GetBucket calls during PollMDLog, got %d", got)
	}

	// "created-later" should now hit syncedBuckets immediately (superseding negative cache, 0 extra RPCs).
	callsAfterPoll := fake.bucketCalls.Load()
	fqdn, zg, found, err := store.ResolveBucket(context.Background(), "created-later")
	if err != nil || !found || fqdn != "s3.eu-west.ceph.example.com." || zg != "eu-west" {
		t.Fatalf("ResolveBucket(created-later) = (%q, %q, %v, %v)", fqdn, zg, found, err)
	}
	if fake.bucketCalls.Load() != callsAfterPoll {
		t.Fatalf("expected zero on-demand GetBucket calls for mdlog-applied bucket")
	}

	// "to-del" was removed from syncedBuckets; lookup now returns not found.
	_, _, found, err = store.ResolveBucket(context.Background(), "to-del")
	if err != nil || found {
		t.Fatalf("expected to-del to be deleted, got found=%v err=%v", found, err)
	}

	// Polling again with no new mdlog entries should issue zero GetBucket calls.
	callsBeforeIdle := fake.bucketCalls.Load()
	if err := store.PollMDLog(context.Background()); err != nil {
		t.Fatalf("idle PollMDLog: %v", err)
	}
	if fake.bucketCalls.Load() != callsBeforeIdle {
		t.Fatalf("expected 0 GetBucket calls on idle PollMDLog")
	}
}

func TestBucketStoreMDLogPeriodRollover(t *testing.T) {
	cfg := DefaultConfig()
	cfg.GlobalFQDN = "s3.ceph.example.com"
	cfg.ZonegroupTemplate = "s3.{zonegroup}.ceph.example.com"
	cfg.Endpoints = []string{"https://rgw.local"}
	cfg.AccessKey = "k"
	cfg.SecretKey = "s"
	_ = cfg.NormalizeAndValidate()

	fake := &fakeRGWClient{
		period:            samplePeriod(),
		buckets:           map[string]string{"b1": "zg-us-uuid"},
		mdlogPeriod:       "p1",
		mdlogShards:       2,
		mdlogShardEntries: map[int][]MDLogEntry{},
	}

	store := NewBucketStore(&cfg, fake)
	_ = store.RefreshPeriod(context.Background())
	_ = store.InitMDLog(context.Background())
	periodCallsBefore := fake.periodCalls.Load()
	listCallsBefore := fake.listCalls.Load()

	// Roll over to new period p2.
	fake.mu.Lock()
	fake.mdlogPeriod = "p2"
	fake.mu.Unlock()

	if err := store.PollMDLog(context.Background()); err != nil {
		t.Fatalf("PollMDLog on rollover: %v", err)
	}
	if fake.periodCalls.Load() != periodCallsBefore+1 {
		t.Fatalf("expected RefreshPeriod on mdlog period change")
	}
	if fake.listCalls.Load() != listCallsBefore+1 {
		t.Fatalf("expected reconciling SyncBuckets on mdlog period change")
	}
}

func TestBucketStoreMDLogAutoDiscoverMasterZone(t *testing.T) {
	var masterMDLogHits atomic.Int32
	var secondaryMDLogHits atomic.Int32

	masterSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/admin/log":
			masterMDLogHits.Add(1)
			q := r.URL.Query()
			if _, hasInfo := q["info"]; hasInfo && q.Get("id") == "" {
				_, _ = w.Write([]byte(`{"num_objects":1,"period":"p1"}`))
				return
			}
			if _, hasInfo := q["info"]; hasInfo {
				_, _ = w.Write([]byte(`{"marker":"m0"}`))
				return
			}
			_, _ = w.Write([]byte(`{"marker":"m1","truncated":false,"entries":[{"id":"m1","section":"bucket","name":"from-master"}]}`))
		case "/admin/bucket":
			_, _ = w.Write([]byte(`{"bucket":"from-master","zonegroup":"zg-eu-uuid"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer masterSrv.Close()

	secondarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/admin/realm/period":
			_, _ = w.Write([]byte(`{
				"id": "p1",
				"epoch": 1,
				"master_zonegroup": "zg-us-uuid",
				"master_zone": "z-master",
				"period_map": {
					"id": "p1",
					"zonegroups": [
						{
							"id": "zg-us-uuid",
							"name": "us-east",
							"is_master": "true",
							"master_zone": "z-master",
							"zones": [
								{"id": "z-master", "name": "us-east-1", "endpoints": ["` + masterSrv.URL + `"]}
							]
						},
						{
							"id": "zg-eu-uuid",
							"name": "eu-west",
							"is_master": "false"
						}
					]
				}
			}`))
		case "/admin/log":
			secondaryMDLogHits.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer secondarySrv.Close()

	cfg := DefaultConfig()
	cfg.GlobalFQDN = "s3.ceph.example.com"
	cfg.ZonegroupTemplate = "s3.{zonegroup}.ceph.example.com"
	cfg.Endpoints = []string{secondarySrv.URL}
	cfg.AccessKey = "k"
	cfg.SecretKey = "s"
	cfg.MDLogAutoDiscoverMaster = true
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatalf("validate: %v", err)
	}

	client, err := NewAdminClient(&cfg)
	if err != nil {
		t.Fatalf("NewAdminClient: %v", err)
	}
	store := NewBucketStore(&cfg, client)

	if err := store.RefreshPeriod(context.Background()); err != nil {
		t.Fatalf("RefreshPeriod: %v", err)
	}
	if err := store.InitMDLog(context.Background()); err != nil {
		t.Fatalf("InitMDLog: %v", err)
	}
	if err := store.PollMDLog(context.Background()); err != nil {
		t.Fatalf("PollMDLog: %v", err)
	}

	if secondaryMDLogHits.Load() != 0 {
		t.Fatalf("expected secondary RGW to receive 0 mdlog requests, got %d", secondaryMDLogHits.Load())
	}
	if masterMDLogHits.Load() == 0 {
		t.Fatalf("expected master RGW to receive mdlog requests")
	}

	fqdn, zg, found, err := store.ResolveBucket(context.Background(), "from-master")
	if err != nil || !found || fqdn != "s3.eu-west.ceph.example.com." || zg != "eu-west" {
		t.Fatalf("ResolveBucket(from-master) = (%q, %q, %v, %v)", fqdn, zg, found, err)
	}
}
