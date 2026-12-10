package cephrgw

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	clog "github.com/coredns/coredns/plugin/pkg/log"
	"golang.org/x/sync/singleflight"
)

var log = clog.NewWithPlugin(PluginName)

const maxOnDemandCacheEntries = 100000

type cacheEntry struct {
	zonegroup string
	found     bool
	fetchedAt time.Time
	expiresAt time.Time
}

// BucketStore maintains the realm zonegroup topology and hybrid bucket-to-zonegroup mapping
// (incremental RGW mdlog tailing + periodic background full sync + singleflight on-demand lookups).
type BucketStore struct {
	cfg    *Config
	client RGWClient

	mu                 sync.RWMutex
	periodLoaded       bool
	masterZonegroupID  string
	zgByID             map[string]*Zonegroup
	zgByName           map[string]*Zonegroup
	zgByAPIName        map[string]*Zonegroup
	syncedBuckets      map[string]string
	syncedAt           time.Time
	onDemand           map[string]cacheEntry
	lastPeriodMissSync time.Time

	// mdlog state
	mdlogClient         RGWClient
	mdlogClientExplicit bool
	mdlogMasterEps      []string
	mdlogMu             sync.Mutex
	mdlogInitialized    bool
	mdlogPeriod         string
	mdlogShards         int
	mdlogMarkers        []string

	bucketSF singleflight.Group
	periodSF singleflight.Group
	nowFunc  func() time.Time

	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

// NewBucketStore creates a new BucketStore backed by the provided RGWClient.
func NewBucketStore(cfg *Config, client RGWClient) *BucketStore {
	mdlogClient := client
	explicit := false
	if len(cfg.MDLogEndpoints) > 0 {
		if cloner, ok := client.(EndpointCloner); ok {
			if cloned, err := cloner.WithEndpoints(cfg.MDLogEndpoints); err == nil {
				mdlogClient = cloned
				explicit = true
			} else {
				log.Warningf("failed configuring explicit mdlog_endpoint client, falling back to primary endpoint: %v", err)
			}
		}
	}

	return &BucketStore{
		cfg:                 cfg,
		client:              client,
		mdlogClient:         mdlogClient,
		mdlogClientExplicit: explicit,
		zgByID:              make(map[string]*Zonegroup),
		zgByName:            make(map[string]*Zonegroup),
		zgByAPIName:         make(map[string]*Zonegroup),
		syncedBuckets:       make(map[string]string),
		onDemand:            make(map[string]cacheEntry),
		nowFunc:             time.Now,
		stopCh:              make(chan struct{}),
	}
}

// SetMDLogClient overrides the client used for /admin/log?type=metadata polling (primarily for tests).
func (s *BucketStore) SetMDLogClient(client RGWClient) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mdlogClient = client
	s.mdlogClientExplicit = true
}

func (s *BucketStore) getMDLogClient() RGWClient {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.mdlogClient != nil {
		return s.mdlogClient
	}
	return s.client
}

// Start performs an initial bounded period load and launches background refresh, sync, and mdlog loops.
func (s *BucketStore) Start() {
	initCtx, cancel := context.WithTimeout(context.Background(), s.cfg.LookupTimeout)
	if err := s.RefreshPeriod(initCtx); err != nil {
		log.Warningf("initial realm period refresh failed (will retry in background): %v", err)
	}
	cancel()

	if s.cfg.PeriodRefresh > 0 {
		s.wg.Add(1)
		go s.periodRefreshLoop()
	}

	if s.cfg.SyncInterval > 0 || s.cfg.MDLogInterval > 0 {
		s.wg.Add(1)
		go s.syncAndMDLogLoop()
	}
}

// Stop terminates background refresh goroutines and waits for them to exit.
func (s *BucketStore) Stop() {
	s.stopOnce.Do(func() {
		close(s.stopCh)
	})
	s.wg.Wait()
}

// Ready reports whether the store has enough topology information to serve traffic.
func (s *BucketStore) Ready() bool {
	s.mu.RLock()
	loaded := s.periodLoaded
	s.mu.RUnlock()

	if loaded {
		return true
	}
	// If static configuration can resolve zonegroups without the realm period, report ready.
	return !s.cfg.PeriodAutoDiscover && (s.cfg.ZonegroupTemplate != "" || len(s.cfg.ZonegroupOverrides) > 0)
}

func (s *BucketStore) periodRefreshLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(s.cfg.PeriodRefresh)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			ctx, cancel := s.contextWithStop(maxDuration(s.cfg.LookupTimeout*2, 10*time.Second))
			if err := s.RefreshPeriod(ctx); err != nil && !errors.Is(err, context.Canceled) {
				log.Warningf("background realm period refresh failed: %v", err)
			}
			cancel()
		}
	}
}

// syncAndMDLogLoop coordinates startup ordering (snapshot mdlog markers BEFORE initial full sync
// so no bucket changes are missed during startup), then drives both periodic full reconciliation
// and incremental mdlog tailing.
func (s *BucketStore) syncAndMDLogLoop() {
	defer s.wg.Done()

	if s.cfg.MDLogInterval > 0 {
		ctx, cancel := s.contextWithStop(maxDuration(s.cfg.LookupTimeout*4, 30*time.Second))
		if err := s.InitMDLog(ctx); err != nil && !errors.Is(err, context.Canceled) {
			log.Warningf("initial mdlog cursor snapshot failed (will retry): %v", err)
		}
		cancel()
	}

	if s.cfg.SyncInterval > 0 {
		s.runSyncOnce()
	}

	var syncCh <-chan time.Time
	if s.cfg.SyncInterval > 0 {
		t := time.NewTicker(s.cfg.SyncInterval)
		defer t.Stop()
		syncCh = t.C
	}

	var mdlogCh <-chan time.Time
	if s.cfg.MDLogInterval > 0 {
		t := time.NewTicker(s.cfg.MDLogInterval)
		defer t.Stop()
		mdlogCh = t.C
	}

	for {
		select {
		case <-s.stopCh:
			return
		case <-mdlogCh:
			timeout := maxDuration(s.cfg.MDLogInterval*4, 30*time.Second)
			ctx, cancel := s.contextWithStop(timeout)
			if err := s.PollMDLog(ctx); err != nil && !errors.Is(err, context.Canceled) {
				log.Warningf("mdlog poll failed: %v", err)
			}
			cancel()
		case <-syncCh:
			s.runSyncOnce()
		}
	}
}

func (s *BucketStore) runSyncOnce() {
	timeout := maxDuration(s.cfg.SyncInterval/2, 30*time.Second)
	ctx, cancel := s.contextWithStop(timeout)
	defer cancel()

	if err := s.SyncBuckets(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Warningf("background bucket sync failed: %v", err)
	}
}

func (s *BucketStore) contextWithStop(timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	done := make(chan struct{})
	go func() {
		select {
		case <-s.stopCh:
			cancel()
		case <-done:
		}
	}()
	return ctx, func() {
		close(done)
		cancel()
	}
}

// RefreshPeriod queries Ceph RGW for the active realm period and updates the zonegroup topology
// (and auto-discovered metadata master zone mdlog endpoints if configured).
func (s *BucketStore) RefreshPeriod(ctx context.Context) error {
	_, err, _ := s.periodSF.Do("period", func() (any, error) {
		period, err := s.client.GetPeriod(ctx)
		if err != nil {
			return nil, err
		}

		byID := make(map[string]*Zonegroup, len(period.PeriodMap.Zonegroups))
		byName := make(map[string]*Zonegroup, len(period.PeriodMap.Zonegroups))
		byAPIName := make(map[string]*Zonegroup, len(period.PeriodMap.Zonegroups))
		masterID := strings.TrimSpace(period.MasterZonegroup)

		for i := range period.PeriodMap.Zonegroups {
			zgCopy := period.PeriodMap.Zonegroups[i]
			zg := &zgCopy
			if zg.ID != "" {
				byID[strings.ToLower(zg.ID)] = zg
			}
			if zg.Name != "" {
				byName[strings.ToLower(zg.Name)] = zg
			}
			if zg.APIName != "" {
				byAPIName[strings.ToLower(zg.APIName)] = zg
			}
			if masterID == "" && bool(zg.IsMaster) {
				if zg.ID != "" {
					masterID = zg.ID
				} else {
					masterID = zg.Name
				}
			}
		}

		masterEps := period.MasterZoneEndpoints()
		now := s.nowFunc()

		s.mu.Lock()
		s.zgByID = byID
		s.zgByName = byName
		s.zgByAPIName = byAPIName
		s.masterZonegroupID = masterID
		s.periodLoaded = true

		if !s.mdlogClientExplicit && s.cfg.MDLogAutoDiscoverMaster && len(masterEps) > 0 {
			if !slices.Equal(s.mdlogMasterEps, masterEps) {
				if cloner, ok := s.client.(EndpointCloner); ok {
					if cloned, cloneErr := cloner.WithEndpoints(masterEps); cloneErr == nil {
						s.mdlogClient = cloned
						s.mdlogMasterEps = masterEps
						log.Infof("mdlog tailing targeting metadata master zone endpoints: %v", masterEps)
					} else {
						log.Warningf("failed configuring auto-discovered master zone mdlog endpoints %v: %v", masterEps, cloneErr)
					}
				}
			}
		}
		s.mu.Unlock()

		zonegroupsKnown.Set(float64(len(period.PeriodMap.Zonegroups)))
		lastPeriodRefreshTimestamp.Set(float64(now.Unix()))
		return nil, nil
	})
	return err
}

// InitMDLog discovers the mdlog shard count and snapshots each shard's current head marker.
func (s *BucketStore) InitMDLog(ctx context.Context) error {
	s.mdlogMu.Lock()
	defer s.mdlogMu.Unlock()

	return s.initMDLogLocked(ctx)
}

func (s *BucketStore) initMDLogLocked(ctx context.Context) error {
	client := s.getMDLogClient()
	info, err := client.GetMDLogInfo(ctx)
	if err != nil {
		return fmt.Errorf("get mdlog info: %w", err)
	}

	numShards := info.ShardCount()
	if numShards <= 0 {
		s.mdlogInitialized = false
		s.mdlogShards = 0
		s.mdlogMarkers = nil
		mdlogShardsGauge.Set(0)
		return nil
	}

	markers := make([]string, numShards)
	err = runBounded(ctx, numShards, s.cfg.MDLogConcurrency, func(shard int) error {
		shardInfo, shardErr := client.GetMDLogShardInfo(ctx, shard, info.Period)
		if shardErr != nil {
			return fmt.Errorf("shard %d info: %w", shard, shardErr)
		}
		markers[shard] = shardInfo.Marker
		return nil
	})
	if err != nil {
		return err
	}

	s.mdlogPeriod = info.Period
	s.mdlogShards = numShards
	s.mdlogMarkers = markers
	s.mdlogInitialized = true

	mdlogShardsGauge.Set(float64(numShards))
	return nil
}

// PollMDLog tails all RGW metadata log shards from their saved markers and applies
// incremental bucket additions, zonegroup updates, and deletions to the in-memory store.
func (s *BucketStore) PollMDLog(ctx context.Context) error {
	s.mdlogMu.Lock()
	defer s.mdlogMu.Unlock()

	if !s.mdlogInitialized {
		return s.initMDLogLocked(ctx)
	}

	client := s.getMDLogClient()
	info, err := client.GetMDLogInfo(ctx)
	if err != nil {
		return fmt.Errorf("get mdlog info: %w", err)
	}

	numShards := info.ShardCount()
	if (info.Period != "" && s.mdlogPeriod != "" && info.Period != s.mdlogPeriod) || numShards != s.mdlogShards {
		log.Infof("mdlog period or shard layout changed (period %q->%q, shards %d->%d); refreshing period and re-initializing cursors",
			s.mdlogPeriod, info.Period, s.mdlogShards, numShards)
		if pErr := s.RefreshPeriod(ctx); pErr != nil {
			log.Warningf("period refresh after mdlog epoch change failed: %v", pErr)
		}
		if initErr := s.initMDLogLocked(ctx); initErr != nil {
			return initErr
		}
		if s.cfg.SyncInterval > 0 {
			if syncErr := s.SyncBuckets(ctx); syncErr != nil {
				log.Warningf("reconciling bucket sync after period change failed: %v", syncErr)
			}
		}
		return nil
	}

	if numShards <= 0 {
		return nil
	}

	var touchedMu sync.Mutex
	touchedBuckets := make(map[string]struct{})
	newMarkers := make([]string, numShards)
	copy(newMarkers, s.mdlogMarkers)

	const maxPagesPerShard = 100
	var shardErrs int
	var shardErrMu sync.Mutex

	_ = runBounded(ctx, numShards, s.cfg.MDLogConcurrency, func(shard int) error {
		marker := s.mdlogMarkers[shard]
		for page := 0; page < maxPagesPerShard; page++ {
			res, listErr := client.ListMDLogEntries(ctx, shard, s.mdlogPeriod, marker, s.cfg.MDLogMaxEntries)
			if listErr != nil {
				log.Warningf("mdlog list shard %d failed: %v", shard, listErr)
				shardErrMu.Lock()
				shardErrs++
				shardErrMu.Unlock()
				return nil
			}

			for _, entry := range res.Entries {
				if bucket, ok := bucketNameFromMDLogEntry(entry); ok {
					touchedMu.Lock()
					touchedBuckets[bucket] = struct{}{}
					touchedMu.Unlock()
				}
			}

			if res.Marker != "" && res.Marker != marker {
				marker = res.Marker
				newMarkers[shard] = marker
			}
			if !res.Truncated || res.Marker == "" {
				break
			}
		}
		return nil
	})

	s.mdlogMarkers = newMarkers

	if len(touchedBuckets) > 0 {
		buckets := make([]string, 0, len(touchedBuckets))
		for b := range touchedBuckets {
			buckets = append(buckets, b)
		}
		s.applyMDLogBucketChanges(ctx, client, buckets)
	}

	if shardErrs == 0 {
		lastMDLogPollTimestamp.Set(float64(s.nowFunc().Unix()))
	} else if shardErrs == numShards {
		return fmt.Errorf("all %d mdlog shards failed to poll", numShards)
	}
	return nil
}

func (s *BucketStore) applyMDLogBucketChanges(ctx context.Context, client RGWClient, buckets []string) {
	_ = runBounded(ctx, len(buckets), s.cfg.MDLogConcurrency, func(idx int) error {
		bucket := buckets[idx]
		lookupCtx, cancel := context.WithTimeout(ctx, s.cfg.LookupTimeout)
		info, err := client.GetBucket(lookupCtx, bucket)
		cancel()

		key := strings.ToLower(strings.TrimSpace(bucket))
		now := s.nowFunc()

		if errors.Is(err, ErrBucketNotFound) {
			s.mu.Lock()
			delete(s.syncedBuckets, key)
			delete(s.onDemand, key)
			s.syncedAt = now
			total := len(s.syncedBuckets)
			s.mu.Unlock()

			bucketsSynced.Set(float64(total))
			mdlogEventsTotal.WithLabelValues("delete").Inc()
			return nil
		}
		if err != nil {
			log.Warningf("mdlog bucket refresh for %q failed: %v", bucket, err)
			mdlogEventsTotal.WithLabelValues("error").Inc()
			return nil
		}

		zg := strings.TrimSpace(info.Zonegroup)
		if zg == "" {
			return nil
		}

		s.mu.Lock()
		s.syncedBuckets[key] = zg
		delete(s.onDemand, key)
		s.syncedAt = now
		total := len(s.syncedBuckets)
		s.mu.Unlock()

		bucketsSynced.Set(float64(total))
		mdlogEventsTotal.WithLabelValues("upsert").Inc()
		return nil
	})
}

// bucketNameFromMDLogEntry extracts the bucket name from a bucket or bucket.instance mdlog entry.
func bucketNameFromMDLogEntry(entry MDLogEntry) (string, bool) {
	section := strings.ToLower(strings.TrimSpace(entry.Section))
	name := strings.TrimSpace(entry.Name)
	if name == "" {
		return "", false
	}

	switch section {
	case "bucket":
		return name, true
	case "bucket.instance":
		if idx := strings.IndexByte(name, ':'); idx > 0 {
			return name[:idx], true
		}
		return name, true
	default:
		return "", false
	}
}

func runBounded(ctx context.Context, count, concurrency int, fn func(i int) error) error {
	if count <= 0 {
		return nil
	}
	if concurrency <= 0 {
		concurrency = 1
	}
	if concurrency > count {
		concurrency = count
	}

	workCh := make(chan int, count)
	for i := 0; i < count; i++ {
		workCh <- i
	}
	close(workCh)

	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)

	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range workCh {
				if ctx.Err() != nil {
					errOnce.Do(func() { firstErr = ctx.Err() })
					return
				}
				if err := fn(idx); err != nil {
					errOnce.Do(func() { firstErr = err })
				}
			}
		}()
	}
	wg.Wait()
	return firstErr
}

// SyncBuckets fetches the full bucket listing from RGW and atomically swaps the synced snapshot.
func (s *BucketStore) SyncBuckets(ctx context.Context) error {
	buckets, err := s.client.ListBuckets(ctx, s.cfg.SyncPageSize)
	if err != nil {
		return err
	}

	next := make(map[string]string, len(buckets))
	for _, b := range buckets {
		name := strings.ToLower(strings.TrimSpace(b.Bucket))
		zg := strings.TrimSpace(b.Zonegroup)
		if name == "" || zg == "" {
			continue
		}
		next[name] = zg
	}

	now := s.nowFunc()
	s.mu.Lock()
	s.syncedBuckets = next
	s.syncedAt = now
	// Prune expired on-demand entries and entries now superseded by the fresh full sync.
	for k, entry := range s.onDemand {
		if now.After(entry.expiresAt) || !entry.fetchedAt.After(now) {
			if _, inSync := next[k]; inSync || now.After(entry.expiresAt) {
				delete(s.onDemand, k)
			}
		}
	}
	s.mu.Unlock()

	bucketsSynced.Set(float64(len(next)))
	lastSyncTimestamp.Set(float64(now.Unix()))
	return nil
}

// BucketResolution holds the resolved target FQDN, zonegroup label, and optional VIP pool.
type BucketResolution struct {
	TargetFQDN string
	Zonegroup  string
	VIPPool    *VIPPool
}

// ResolveBucket resolves a bucket name to its zonegroup FQDN (and optional shuffle-sharded VIP pool).
// Returns (targetFQDN, zonegroupLabel, found, err).
func (s *BucketStore) ResolveBucket(ctx context.Context, bucket string) (string, string, bool, error) {
	res, found, err := s.ResolveBucketDetail(ctx, bucket)
	if err != nil || !found {
		return "", res.Zonegroup, false, err
	}
	return res.TargetFQDN, res.Zonegroup, true, nil
}

// ResolveBucketDetail resolves a bucket name including any configured zonegroup VIP pool.
func (s *BucketStore) ResolveBucketDetail(ctx context.Context, bucket string) (BucketResolution, bool, error) {
	zgID, found, err := s.lookupBucketZonegroup(ctx, bucket)
	if err != nil {
		return BucketResolution{}, false, err
	}
	if !found {
		return BucketResolution{}, false, nil
	}

	zg := s.lookupZonegroup(zgID)
	if zg == nil {
		// Newly added zonegroup or period not loaded yet; attempt a throttled refresh.
		s.maybeRefreshUnknownZonegroup(ctx)
		zg = s.lookupZonegroup(zgID)
	}

	label := zgLabelFor(zg, zgID)
	fqdn, ok := s.cfg.resolveZonegroupFQDN(zg, zgID, bucket)
	if !ok {
		return BucketResolution{Zonegroup: label}, false, fmt.Errorf("cannot resolve FQDN for zonegroup %q (bucket %q)", zgID, bucket)
	}
	pool, _ := s.cfg.resolveZonegroupVIPPool(zg, zgID)
	return BucketResolution{
		TargetFQDN: fqdn,
		Zonegroup:  label,
		VIPPool:    pool,
	}, true, nil
}

// ResolveDefaultFQDN resolves the configured default (or master) zonegroup FQDN.
func (s *BucketStore) ResolveDefaultFQDN() (string, string, bool) {
	res, ok := s.ResolveDefaultDetail("")
	return res.TargetFQDN, res.Zonegroup, ok
}

// ResolveDefaultDetail resolves the default (or master) zonegroup FQDN and optional VIP pool
// for a given bucket name (used when hashing {shard} for unknown/pre-CreateBucket queries).
func (s *BucketStore) ResolveDefaultDetail(bucket string) (BucketResolution, bool) {
	defaultZG := s.cfg.DefaultZonegroup

	s.mu.RLock()
	masterID := s.masterZonegroupID
	s.mu.RUnlock()

	rawID := defaultZG
	if strings.EqualFold(defaultZG, DefaultZonegroupMaster) {
		if masterID == "" {
			// Check if an explicit "master" override was provided in Corefile.
			if fqdn, ok := s.cfg.ZonegroupOverrides[DefaultZonegroupMaster]; ok {
				pool, _ := s.cfg.resolveZonegroupVIPPool(nil, DefaultZonegroupMaster)
				return BucketResolution{TargetFQDN: fqdn, Zonegroup: DefaultZonegroupMaster, VIPPool: pool}, true
			}
			return BucketResolution{}, false
		}
		rawID = masterID
	}

	zg := s.lookupZonegroup(rawID)
	fqdn, ok := s.cfg.resolveZonegroupFQDN(zg, rawID, bucket)
	if !ok {
		return BucketResolution{}, false
	}
	pool, _ := s.cfg.resolveZonegroupVIPPool(zg, rawID)
	return BucketResolution{
		TargetFQDN: fqdn,
		Zonegroup:  zgLabelFor(zg, rawID),
		VIPPool:    pool,
	}, true
}

// MatchZonegroupVIPPool checks if qname matches a zonegroup or shuffle-shard target FQDN
// that has a configured VIPPool, enabling direct A/AAAA serving for zonegroup/shard names.
func (s *BucketStore) MatchZonegroupVIPPool(qname string) (*VIPPool, string, bool) {
	if len(s.cfg.ZonegroupVIPPools) == 0 {
		return nil, "", false
	}
	normQ := normalizeFQDN(qname)

	s.mu.RLock()
	zgs := make([]*Zonegroup, 0, len(s.zgByID))
	for _, zg := range s.zgByID {
		zgs = append(zgs, zg)
	}
	s.mu.RUnlock()

	checkMatch := func(zg *Zonegroup, rawID string) (*VIPPool, string, bool) {
		pool, ok := s.cfg.resolveZonegroupVIPPool(zg, rawID)
		if !ok {
			return nil, "", false
		}
		label := zgLabelFor(zg, rawID)

		// 1. Check explicit override match.
		for _, k := range zonegroupLookupKeys(zg, rawID) {
			if ov, exists := s.cfg.ZonegroupOverrides[k]; exists && ov == normQ {
				return pool, label, true
			}
		}

		// 2. Check template match (both sharded and unsharded).
		if s.cfg.ZonegroupTemplate != "" {
			zgName := rawID
			zgAPIName := rawID
			zgID := rawID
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
			base := strings.NewReplacer(
				"{zonegroup}", strings.ToLower(zgName),
				"{api_name}", strings.ToLower(zgAPIName),
				"{id}", strings.ToLower(zgID),
			).Replace(s.cfg.ZonegroupTemplate)

			if strings.Contains(base, "{shard}") {
				shards := s.cfg.ShuffleShards
				if shards <= 0 {
					shards = DefaultShuffleShards
				}
				for i := 0; i < shards; i++ {
					cand := normalizeFQDN(strings.ReplaceAll(base, "{shard}", strconv.Itoa(i)))
					if cand == normQ {
						return pool, label, true
					}
				}
			} else if normalizeFQDN(base) == normQ {
				return pool, label, true
			}
		}

		// 3. Check period hostnames (excluding global_fqdn).
		if s.cfg.PeriodAutoDiscover && zg != nil {
			for _, h := range zg.Hostnames {
				fqdn := normalizeFQDN(h)
				if fqdn != "" && fqdn != s.cfg.GlobalFQDN && fqdn == normQ {
					return pool, label, true
				}
			}
		}
		return nil, "", false
	}

	for _, zg := range zgs {
		if pool, label, ok := checkMatch(zg, zg.ID); ok {
			return pool, label, true
		}
	}
	for key := range s.cfg.ZonegroupVIPPools {
		if pool, label, ok := checkMatch(nil, key); ok {
			return pool, label, true
		}
	}
	return nil, "", false
}

func (s *BucketStore) lookupBucketZonegroup(ctx context.Context, bucket string) (string, bool, error) {
	key := strings.ToLower(strings.TrimSpace(bucket))
	now := s.nowFunc()

	s.mu.RLock()
	syncedZG, inSync := s.syncedBuckets[key]
	syncedAt := s.syncedAt
	entry, inOnDemand := s.onDemand[key]
	s.mu.RUnlock()

	if inSync && (!inOnDemand || syncedAt.After(entry.fetchedAt)) {
		cacheLookupsTotal.WithLabelValues("sync").Inc()
		return syncedZG, true, nil
	}
	if inOnDemand && now.Before(entry.expiresAt) {
		if entry.found {
			cacheLookupsTotal.WithLabelValues("ondemand_positive").Inc()
			return entry.zonegroup, true, nil
		}
		cacheLookupsTotal.WithLabelValues("ondemand_negative").Inc()
		return "", false, nil
	}

	cacheLookupsTotal.WithLabelValues("miss").Inc()

	type lookupResult struct {
		zonegroup string
		found     bool
	}

	resAny, err, _ := s.bucketSF.Do(key, func() (any, error) {
		lookupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.LookupTimeout)
		defer cancel()

		info, err := s.client.GetBucket(lookupCtx, bucket)
		fetchedAt := s.nowFunc()

		if errors.Is(err, ErrBucketNotFound) {
			if s.cfg.NegativeCacheTTL > 0 {
				s.putOnDemand(key, cacheEntry{
					found:     false,
					fetchedAt: fetchedAt,
					expiresAt: fetchedAt.Add(s.cfg.NegativeCacheTTL),
				})
			}
			return lookupResult{found: false}, nil
		}
		if err != nil {
			return lookupResult{}, err
		}

		zg := strings.TrimSpace(info.Zonegroup)
		if zg == "" {
			return lookupResult{}, fmt.Errorf("rgw returned empty zonegroup for bucket %q", bucket)
		}

		if s.cfg.CacheTTL > 0 {
			s.putOnDemand(key, cacheEntry{
				zonegroup: zg,
				found:     true,
				fetchedAt: fetchedAt,
				expiresAt: fetchedAt.Add(s.cfg.CacheTTL),
			})
		}
		return lookupResult{zonegroup: zg, found: true}, nil
	})
	if err != nil {
		return "", false, err
	}
	res := resAny.(lookupResult)
	return res.zonegroup, res.found, nil
}

func (s *BucketStore) putOnDemand(key string, entry cacheEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.onDemand) >= maxOnDemandCacheEntries {
		now := s.nowFunc()
		for k, v := range s.onDemand {
			if now.After(v.expiresAt) {
				delete(s.onDemand, k)
			}
		}
		// If still at capacity after pruning expired entries, drop one arbitrary entry.
		if len(s.onDemand) >= maxOnDemandCacheEntries {
			for k := range s.onDemand {
				delete(s.onDemand, k)
				break
			}
		}
	}
	s.onDemand[key] = entry
}

func (s *BucketStore) lookupZonegroup(identifier string) *Zonegroup {
	key := strings.ToLower(strings.TrimSpace(identifier))
	if key == "" {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	if zg, ok := s.zgByID[key]; ok {
		return zg
	}
	if zg, ok := s.zgByName[key]; ok {
		return zg
	}
	if zg, ok := s.zgByAPIName[key]; ok {
		return zg
	}
	return nil
}

func (s *BucketStore) maybeRefreshUnknownZonegroup(ctx context.Context) {
	now := s.nowFunc()
	s.mu.Lock()
	if now.Sub(s.lastPeriodMissSync) < 5*time.Second {
		s.mu.Unlock()
		return
	}
	s.lastPeriodMissSync = now
	s.mu.Unlock()

	refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.LookupTimeout)
	defer cancel()
	if err := s.RefreshPeriod(refreshCtx); err != nil {
		log.Warningf("on-demand realm period refresh failed: %v", err)
	}
}

func zgLabelFor(zg *Zonegroup, fallback string) string {
	if zg != nil {
		if zg.Name != "" {
			return zg.Name
		}
		if zg.APIName != "" {
			return zg.APIName
		}
		if zg.ID != "" {
			return zg.ID
		}
	}
	return fallback
}

func maxDuration(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}
