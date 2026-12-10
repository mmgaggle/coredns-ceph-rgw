package cephrgw

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestFlexBoolUnmarshal(t *testing.T) {
	tests := []struct {
		input   string
		want    bool
		wantErr bool
	}{
		{`true`, true, false},
		{`false`, false, false},
		{`"true"`, true, false},
		{`"TRUE"`, true, false},
		{`"false"`, false, false},
		{`"1"`, true, false},
		{`"0"`, false, false},
		{`1`, true, false},
		{`0`, false, false},
		{`null`, false, false},
		{`"invalid"`, false, true},
	}

	for _, tc := range tests {
		var b FlexBool
		err := json.Unmarshal([]byte(tc.input), &b)
		if tc.wantErr {
			if err == nil {
				t.Errorf("FlexBool(%s): expected error, got nil", tc.input)
			}
			continue
		}
		if err != nil {
			t.Errorf("FlexBool(%s): unexpected error: %v", tc.input, err)
			continue
		}
		if bool(b) != tc.want {
			t.Errorf("FlexBool(%s) = %v, want %v", tc.input, bool(b), tc.want)
		}
	}
}

func TestSignAWSV4(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://rgw.ceph.example.com/admin/bucket?bucket=my-bucket&format=json&stats=false", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	fixedTime := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	signAWSV4(req, "AKIAEXAMPLE", "SECRETEXAMPLE", "us-east-1", "s3", nil, fixedTime)

	if got := req.Header.Get("X-Amz-Date"); got != "20261210T120000Z" {
		t.Fatalf("X-Amz-Date = %q, want 20261210T120000Z", got)
	}
	wantPayloadHash := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	if got := req.Header.Get("X-Amz-Content-Sha256"); got != wantPayloadHash {
		t.Fatalf("X-Amz-Content-Sha256 = %q, want %q", got, wantPayloadHash)
	}
	auth := req.Header.Get("Authorization")
	wantPrefix := "AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20261210/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature="
	if !strings.HasPrefix(auth, wantPrefix) {
		t.Fatalf("Authorization = %q, want prefix %q", auth, wantPrefix)
	}
	sig := strings.TrimPrefix(auth, wantPrefix)
	if len(sig) != 64 {
		t.Fatalf("signature length = %d, want 64 hex chars", len(sig))
	}

	// Verify deterministic signing with different query parameter ordering produces identical signature.
	req2, _ := http.NewRequest(http.MethodGet, "https://rgw.ceph.example.com/admin/bucket?stats=false&bucket=my-bucket&format=json", nil)
	signAWSV4(req2, "AKIAEXAMPLE", "SECRETEXAMPLE", "us-east-1", "s3", nil, fixedTime)
	if req2.Header.Get("Authorization") != auth {
		t.Fatalf("signature changed with query parameter order:\n%s\nvs\n%s", req2.Header.Get("Authorization"), auth)
	}
}

func TestAdminClientGetPeriodAndBucket(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=admin-key/") {
			w.WriteHeader(http.StatusForbidden)
			return
		}

		switch r.URL.Path {
		case "/admin/realm/period":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"id": "period-1",
				"epoch": 3,
				"master_zonegroup": "zg-us-id",
				"period_map": {
					"id": "period-1",
					"zonegroups": [
						{
							"id": "zg-us-id",
							"name": "us-east",
							"api_name": "us-east-1",
							"is_master": "true",
							"hostnames": ["s3.ceph.example.com", "s3.us-east.ceph.example.com"],
							"endpoints": ["https://s3.us-east.ceph.example.com:443"]
						},
						{
							"id": "zg-eu-id",
							"name": "eu-west",
							"api_name": "eu-west-1",
							"is_master": false,
							"hostnames": ["s3.eu-west.ceph.example.com"],
							"endpoints": ["https://s3.eu-west.ceph.example.com:443"]
						}
					]
				}
			}`))
		case "/admin/bucket":
			bucket := r.URL.Query().Get("bucket")
			if bucket == "alpha" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"bucket":"alpha","zonegroup":"zg-eu-id","placement_rule":"default-placement"}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"Code":"NoSuchBucket"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cfg := DefaultConfig()
	cfg.GlobalFQDN = "s3.ceph.example.com"
	cfg.Endpoints = []string{srv.URL}
	cfg.AccessKey = "admin-key"
	cfg.SecretKey = "admin-secret"
	if err := cfg.NormalizeAndValidate(); err != nil {
		t.Fatalf("validate config: %v", err)
	}

	client, err := NewAdminClient(&cfg)
	if err != nil {
		t.Fatalf("NewAdminClient: %v", err)
	}

	period, err := client.GetPeriod(context.Background())
	if err != nil {
		t.Fatalf("GetPeriod: %v", err)
	}
	if period.MasterZonegroup != "zg-us-id" || len(period.PeriodMap.Zonegroups) != 2 {
		t.Fatalf("unexpected period: %+v", period)
	}
	if !bool(period.PeriodMap.Zonegroups[0].IsMaster) || bool(period.PeriodMap.Zonegroups[1].IsMaster) {
		t.Fatalf("unexpected IsMaster flags: %+v", period.PeriodMap.Zonegroups)
	}

	info, err := client.GetBucket(context.Background(), "alpha")
	if err != nil {
		t.Fatalf("GetBucket(alpha): %v", err)
	}
	if info.Zonegroup != "zg-eu-id" {
		t.Fatalf("bucket zonegroup = %q, want zg-eu-id", info.Zonegroup)
	}

	_, err = client.GetBucket(context.Background(), "missing")
	if !errors.Is(err, ErrBucketNotFound) {
		t.Fatalf("GetBucket(missing) err = %v, want ErrBucketNotFound", err)
	}
}

func TestAdminClientListBucketsPaginatedAndFlat(t *testing.T) {
	t.Run("paginated", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			marker := r.URL.Query().Get("marker")
			w.Header().Set("Content-Type", "application/json")
			switch marker {
			case "":
				_, _ = w.Write([]byte(`{
					"buckets": [
						{"bucket":"b1","zonegroup":"zg-1"},
						{"bucket":"b2","zonegroup":"zg-2"}
					],
					"count": 2,
					"truncated": true,
					"marker": "b2"
				}`))
			case "b2":
				_, _ = w.Write([]byte(`{
					"buckets": [
						{"bucket":"b3","zonegroup":"zg-1"}
					],
					"count": 1,
					"truncated": false,
					"marker": ""
				}`))
			default:
				t.Errorf("unexpected marker %q", marker)
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		cfg := DefaultConfig()
		cfg.GlobalFQDN = "s3.ceph.example.com"
		cfg.Endpoints = []string{srv.URL}
		cfg.AccessKey = "k"
		cfg.SecretKey = "s"
		_ = cfg.NormalizeAndValidate()

		client, _ := NewAdminClient(&cfg)
		buckets, err := client.ListBuckets(context.Background(), 2)
		if err != nil {
			t.Fatalf("ListBuckets: %v", err)
		}
		if len(buckets) != 3 {
			t.Fatalf("len(buckets) = %d, want 3", len(buckets))
		}
	})

	t.Run("flat_array", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"bucket":"only","zonegroup":"zg-1"}]`))
		}))
		defer srv.Close()

		cfg := DefaultConfig()
		cfg.GlobalFQDN = "s3.ceph.example.com"
		cfg.Endpoints = []string{srv.URL}
		cfg.AccessKey = "k"
		cfg.SecretKey = "s"
		_ = cfg.NormalizeAndValidate()

		client, _ := NewAdminClient(&cfg)
		buckets, err := client.ListBuckets(context.Background(), 100)
		if err != nil {
			t.Fatalf("ListBuckets: %v", err)
		}
		if len(buckets) != 1 || buckets[0].Bucket != "only" {
			t.Fatalf("unexpected buckets: %+v", buckets)
		}
	})
}

func TestAdminClientFailover(t *testing.T) {
	var unhealthyHits atomic.Int32
	unhealthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		unhealthyHits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("rgw restarting"))
	}))
	defer unhealthy.Close()

	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"bucket":"ok","zonegroup":"zg-1"}`))
	}))
	defer healthy.Close()

	cfg := DefaultConfig()
	cfg.GlobalFQDN = "s3.ceph.example.com"
	cfg.Endpoints = []string{unhealthy.URL, healthy.URL}
	cfg.AccessKey = "k"
	cfg.SecretKey = "s"
	_ = cfg.NormalizeAndValidate()

	client, _ := NewAdminClient(&cfg)
	info, err := client.GetBucket(context.Background(), "ok")
	if err != nil {
		t.Fatalf("expected failover to succeed, got error: %v", err)
	}
	if info.Zonegroup != "zg-1" {
		t.Fatalf("zonegroup = %q, want zg-1", info.Zonegroup)
	}
	if unhealthyHits.Load() != 1 {
		t.Fatalf("expected unhealthy endpoint to be tried once before failover, got %d", unhealthyHits.Load())
	}
}

func TestAdminClientMDLogAndMasterZoneEndpoints(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/admin/log" || r.URL.Query().Get("type") != "metadata" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		q := r.URL.Query()
		_, hasInfo := q["info"]
		id := q.Get("id")

		if hasInfo && id == "" {
			_, _ = w.Write([]byte(`{"num_objects":2,"period":"p1","realm_epoch":4}`))
			return
		}
		if hasInfo && id != "" {
			_, _ = w.Write([]byte(`{"marker":"m0","last_update":"2026-12-10T01:00:00Z"}`))
			return
		}
		if id == "0" {
			_, _ = w.Write([]byte(`{
				"marker":"m2",
				"truncated":false,
				"entries":[
					{"id":"m1","section":"bucket","name":"b-new"},
					{"id":"m2","section":"bucket.instance","name":"b-new:inst-1"}
				]
			}`))
			return
		}
		// Flat array fallback on shard 1
		_, _ = w.Write([]byte(`[{"id":"m9","section":"bucket","name":"b-flat"}]`))
	}))
	defer srv.Close()

	cfg := DefaultConfig()
	cfg.GlobalFQDN = "s3.ceph.example.com"
	cfg.Endpoints = []string{srv.URL}
	cfg.AccessKey = "k"
	cfg.SecretKey = "s"
	_ = cfg.NormalizeAndValidate()

	client, err := NewAdminClient(&cfg)
	if err != nil {
		t.Fatalf("NewAdminClient: %v", err)
	}

	info, err := client.GetMDLogInfo(context.Background())
	if err != nil {
		t.Fatalf("GetMDLogInfo: %v", err)
	}
	if info.ShardCount() != 2 || info.Period != "p1" || info.RealmEpoch != 4 {
		t.Fatalf("unexpected mdlog info: %+v", info)
	}

	shardInfo, err := client.GetMDLogShardInfo(context.Background(), 0, "p1")
	if err != nil || shardInfo.Marker != "m0" {
		t.Fatalf("GetMDLogShardInfo = (%+v, %v)", shardInfo, err)
	}

	res0, err := client.ListMDLogEntries(context.Background(), 0, "p1", "m0", 100)
	if err != nil || res0.Marker != "m2" || len(res0.Entries) != 2 {
		t.Fatalf("ListMDLogEntries(0) = (%+v, %v)", res0, err)
	}

	res1, err := client.ListMDLogEntries(context.Background(), 1, "p1", "", 100)
	if err != nil || res1.Marker != "m9" || len(res1.Entries) != 1 {
		t.Fatalf("ListMDLogEntries(1 flat) = (%+v, %v)", res1, err)
	}

	// Verify MasterZoneEndpoints extraction.
	p := &Period{
		MasterZonegroup: "zg-us",
		MasterZone:      "z-us-east-1",
		PeriodMap: PeriodMap{
			Zonegroups: []Zonegroup{
				{
					ID:         "zg-us",
					IsMaster:   true,
					MasterZone: "z-us-east-1",
					Endpoints:  []string{"https://zg-fallback.example.com"},
					Zones: []Zone{
						{ID: "z-us-east-1", Name: "us-east-1", Endpoints: []string{"https://master-zone.example.com:443/"}},
						{ID: "z-us-east-2", Name: "us-east-2", Endpoints: []string{"https://secondary-zone.example.com:443"}},
					},
				},
			},
		},
	}
	eps := p.MasterZoneEndpoints()
	if len(eps) != 1 || eps[0] != "https://master-zone.example.com:443" {
		t.Fatalf("MasterZoneEndpoints = %v, want [https://master-zone.example.com:443]", eps)
	}
}
