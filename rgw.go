package cephrgw

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// ErrBucketNotFound is returned when the requested bucket does not exist in RGW.
var ErrBucketNotFound = errors.New("bucket not found")

// FlexBool unmarshals JSON booleans as well as string/numeric representations
// used by Ceph RGW (e.g., "true", "false", true, false).
type FlexBool bool

// UnmarshalJSON implements json.Unmarshaler.
func (b *FlexBool) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" || trimmed == "null" {
		*b = false
		return nil
	}
	if len(trimmed) >= 2 && trimmed[0] == '"' && trimmed[len(trimmed)-1] == '"' {
		unquoted, err := strconv.Unquote(trimmed)
		if err != nil {
			return err
		}
		trimmed = strings.TrimSpace(unquoted)
	}
	switch strings.ToLower(trimmed) {
	case "true", "1", "yes":
		*b = true
		return nil
	case "false", "0", "no", "":
		*b = false
		return nil
	default:
		return fmt.Errorf("cannot unmarshal %q into FlexBool", string(data))
	}
}

// Period models the JSON payload returned by GET /admin/realm/period.
type Period struct {
	ID              string    `json:"id"`
	Epoch           int       `json:"epoch"`
	PeriodMap       PeriodMap `json:"period_map"`
	MasterZonegroup string    `json:"master_zonegroup"`
	MasterZone      string    `json:"master_zone"`
}

// PeriodMap holds the zonegroup topology inside a realm period.
type PeriodMap struct {
	ID         string      `json:"id"`
	Zonegroups []Zonegroup `json:"zonegroups"`
}

// Zonegroup models a zonegroup entry within a Ceph RGW realm period.
type Zonegroup struct {
	ID         string   `json:"id"`
	Name       string   `json:"name"`
	APIName    string   `json:"api_name"`
	IsMaster   FlexBool `json:"is_master"`
	MasterZone string   `json:"master_zone"`
	Endpoints  []string `json:"endpoints"`
	Hostnames  []string `json:"hostnames"`
	Zones      []Zone   `json:"zones"`
}

// Zone models a zone entry within a zonegroup in a Ceph RGW realm period.
type Zone struct {
	ID        string   `json:"id"`
	Name      string   `json:"name"`
	Endpoints []string `json:"endpoints"`
}

// MasterZoneEndpoints returns the HTTP(S) endpoints of the realm's metadata master zone
// (the master zone within the master zonegroup), falling back to the master zonegroup's endpoints.
func (p *Period) MasterZoneEndpoints() []string {
	if p == nil {
		return nil
	}
	var masterZG *Zonegroup
	for i := range p.PeriodMap.Zonegroups {
		zg := &p.PeriodMap.Zonegroups[i]
		if (p.MasterZonegroup != "" && zg.ID == p.MasterZonegroup) || bool(zg.IsMaster) {
			masterZG = zg
			break
		}
	}
	if masterZG == nil {
		return nil
	}
	masterZoneID := strings.TrimSpace(p.MasterZone)
	if masterZoneID == "" {
		masterZoneID = strings.TrimSpace(masterZG.MasterZone)
	}
	if masterZoneID != "" {
		for _, z := range masterZG.Zones {
			if z.ID == masterZoneID && len(z.Endpoints) > 0 {
				return validHTTPEndpoints(z.Endpoints)
			}
		}
	}
	return validHTTPEndpoints(masterZG.Endpoints)
}

func validHTTPEndpoints(raw []string) []string {
	out := make([]string, 0, len(raw))
	for _, ep := range raw {
		u, err := url.Parse(strings.TrimSpace(ep))
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
			continue
		}
		out = append(out, strings.TrimRight(u.String(), "/"))
	}
	return out
}

// MDLogInfo models the JSON payload returned by GET /admin/log?type=metadata&info.
type MDLogInfo struct {
	NumObjects int    `json:"num_objects"`
	NumShards  int    `json:"num_shards"`
	Period     string `json:"period"`
	RealmEpoch int    `json:"realm_epoch"`
}

// ShardCount returns the effective mdlog shard count from either num_objects or num_shards.
func (m *MDLogInfo) ShardCount() int {
	if m == nil {
		return 0
	}
	if m.NumObjects > 0 {
		return m.NumObjects
	}
	return m.NumShards
}

// MDLogShardInfo models the JSON payload returned by GET /admin/log?type=metadata&id=<shard>&info.
type MDLogShardInfo struct {
	Marker     string `json:"marker"`
	LastUpdate string `json:"last_update"`
}

// MDLogEntry models a single metadata log entry returned by GET /admin/log?type=metadata&id=<shard>.
type MDLogEntry struct {
	ID        string `json:"id"`
	Section   string `json:"section"`
	Name      string `json:"name"`
	Timestamp string `json:"timestamp"`
}

// MDLogListResult models the paginated response of GET /admin/log?type=metadata&id=<shard>&extra-info=true.
type MDLogListResult struct {
	Marker    string       `json:"marker"`
	Truncated bool         `json:"truncated"`
	Entries   []MDLogEntry `json:"entries"`
}

// BucketInfo models the JSON payload returned by GET /admin/bucket.
type BucketInfo struct {
	Bucket        string `json:"bucket"`
	Tenant        string `json:"tenant"`
	Zonegroup     string `json:"zonegroup"`
	PlacementRule string `json:"placement_rule"`
	ID            string `json:"id"`
	Owner         string `json:"owner"`
}

type bucketListPage struct {
	Buckets   []BucketInfo `json:"buckets"`
	Count     int          `json:"count"`
	Truncated bool         `json:"truncated"`
	Marker    string       `json:"marker"`
}

// RGWClient defines the Ceph RGW Admin Ops API operations needed by the plugin.
type RGWClient interface {
	GetPeriod(ctx context.Context) (*Period, error)
	GetBucket(ctx context.Context, bucket string) (*BucketInfo, error)
	ListBuckets(ctx context.Context, pageSize int) ([]BucketInfo, error)
	GetMDLogInfo(ctx context.Context) (*MDLogInfo, error)
	GetMDLogShardInfo(ctx context.Context, shard int, period string) (*MDLogShardInfo, error)
	ListMDLogEntries(ctx context.Context, shard int, period, marker string, maxEntries int) (*MDLogListResult, error)
}

// EndpointCloner allows creating a sibling RGWClient targeting different endpoints
// (e.g. auto-discovered metadata master zone endpoints) while reusing credentials and TLS config.
type EndpointCloner interface {
	WithEndpoints(endpoints []string) (RGWClient, error)
}

// AdminClient implements RGWClient using signed HTTP(S) requests against the RGW Admin Ops API.
type AdminClient struct {
	endpoints  []*url.URL
	adminPath  string
	accessKey  string
	secretKey  string
	region     string
	httpClient *http.Client
	nowFunc    func() time.Time
	rrCounter  atomic.Uint64
}

// NewAdminClient constructs a new Ceph RGW Admin Ops API client from Config.
func NewAdminClient(cfg *Config) (*AdminClient, error) {
	endpoints := make([]*url.URL, 0, len(cfg.Endpoints))
	for _, raw := range cfg.Endpoints {
		u, err := url.Parse(raw)
		if err != nil {
			return nil, fmt.Errorf("parse endpoint %q: %w", raw, err)
		}
		endpoints = append(endpoints, u)
	}

	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: cfg.TLSInsecureSkipVerify, //nolint:gosec // explicitly configured by operator
	}
	if cfg.TLSCAFile != "" {
		pemBytes, err := os.ReadFile(cfg.TLSCAFile)
		if err != nil {
			return nil, fmt.Errorf("read tls_ca_file %q: %w", cfg.TLSCAFile, err)
		}
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("failed to parse PEM certificates from %q", cfg.TLSCAFile)
		}
		tlsCfg.RootCAs = pool
	}

	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		TLSClientConfig:       tlsCfg,
	}

	return &AdminClient{
		endpoints: endpoints,
		adminPath: cfg.AdminPath,
		accessKey: cfg.AccessKey,
		secretKey: cfg.SecretKey,
		region:    cfg.Region,
		httpClient: &http.Client{
			Transport: transport,
		},
		nowFunc: time.Now,
	}, nil
}

// WithEndpoints returns a clone of AdminClient targeting the given endpoints while
// sharing the underlying HTTP transport, TLS configuration, and credentials.
func (c *AdminClient) WithEndpoints(rawEndpoints []string) (RGWClient, error) {
	if len(rawEndpoints) == 0 {
		return nil, fmt.Errorf("at least one endpoint is required")
	}
	parsed := make([]*url.URL, 0, len(rawEndpoints))
	for _, raw := range rawEndpoints {
		u, err := url.Parse(strings.TrimSpace(raw))
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
			return nil, fmt.Errorf("invalid endpoint %q", raw)
		}
		parsed = append(parsed, u)
	}
	return &AdminClient{
		endpoints:  parsed,
		adminPath:  c.adminPath,
		accessKey:  c.accessKey,
		secretKey:  c.secretKey,
		region:     c.region,
		httpClient: c.httpClient,
		nowFunc:    c.nowFunc,
	}, nil
}

// GetMDLogInfo fetches metadata log shard count and active period via GET <adminPath>/log?type=metadata&info.
func (c *AdminClient) GetMDLogInfo(ctx context.Context) (*MDLogInfo, error) {
	query := url.Values{}
	query.Set("type", "metadata")
	query.Set("info", "")
	query.Set("format", "json")

	body, status, err := c.doGET(ctx, "mdlog_info", c.adminPath+"/log", query)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("rgw GET mdlog info failed with status %d: %s", status, truncateBody(body))
	}

	var info MDLogInfo
	if err := json.Unmarshal(body, &info); err != nil {
		return nil, fmt.Errorf("decode rgw mdlog info response: %w", err)
	}
	return &info, nil
}

// GetMDLogShardInfo fetches the current marker for a single mdlog shard.
func (c *AdminClient) GetMDLogShardInfo(ctx context.Context, shard int, period string) (*MDLogShardInfo, error) {
	query := url.Values{}
	query.Set("type", "metadata")
	query.Set("id", strconv.Itoa(shard))
	query.Set("info", "")
	query.Set("format", "json")
	if period != "" {
		query.Set("period", period)
	}

	body, status, err := c.doGET(ctx, "mdlog_shard_info", c.adminPath+"/log", query)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("rgw GET mdlog shard %d info failed with status %d: %s", shard, status, truncateBody(body))
	}

	var info MDLogShardInfo
	if err := json.Unmarshal(body, &info); err != nil {
		return nil, fmt.Errorf("decode rgw mdlog shard %d info response: %w", shard, err)
	}
	return &info, nil
}

// ListMDLogEntries fetches incremental metadata log entries from a shard starting after marker.
func (c *AdminClient) ListMDLogEntries(ctx context.Context, shard int, period, marker string, maxEntries int) (*MDLogListResult, error) {
	if maxEntries <= 0 {
		maxEntries = DefaultMDLogMaxEntries
	}
	query := url.Values{}
	query.Set("type", "metadata")
	query.Set("id", strconv.Itoa(shard))
	query.Set("extra-info", "true")
	query.Set("max-entries", strconv.Itoa(maxEntries))
	query.Set("format", "json")
	if period != "" {
		query.Set("period", period)
	}
	if marker != "" {
		query.Set("marker", marker)
	}

	body, status, err := c.doGET(ctx, "mdlog_list", c.adminPath+"/log", query)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("rgw GET mdlog shard %d list failed with status %d: %s", shard, status, truncateBody(body))
	}

	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return &MDLogListResult{Marker: marker}, nil
	}

	// Support both extra-info object responses and flat array responses.
	if trimmed[0] == '[' {
		var entries []MDLogEntry
		if err := json.Unmarshal(trimmed, &entries); err != nil {
			return nil, fmt.Errorf("decode rgw mdlog shard %d array: %w", shard, err)
		}
		nextMarker := marker
		if len(entries) > 0 && entries[len(entries)-1].ID != "" {
			nextMarker = entries[len(entries)-1].ID
		}
		return &MDLogListResult{
			Marker:    nextMarker,
			Truncated: len(entries) >= maxEntries,
			Entries:   entries,
		}, nil
	}

	var res MDLogListResult
	if err := json.Unmarshal(trimmed, &res); err != nil {
		return nil, fmt.Errorf("decode rgw mdlog shard %d response: %w", shard, err)
	}
	if res.Marker == "" && len(res.Entries) > 0 {
		res.Marker = res.Entries[len(res.Entries)-1].ID
	}
	return &res, nil
}

// GetPeriod fetches the active realm period via GET <adminPath>/realm/period.
func (c *AdminClient) GetPeriod(ctx context.Context) (*Period, error) {
	query := url.Values{}
	query.Set("format", "json")

	body, status, err := c.doGET(ctx, "period", c.adminPath+"/realm/period", query)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("rgw GET realm/period failed with status %d: %s", status, truncateBody(body))
	}

	var period Period
	if err := json.Unmarshal(body, &period); err != nil {
		return nil, fmt.Errorf("decode rgw period response: %w", err)
	}
	return &period, nil
}

// GetBucket fetches metadata for a single bucket via GET <adminPath>/bucket?bucket=<name>&stats=false.
func (c *AdminClient) GetBucket(ctx context.Context, bucket string) (*BucketInfo, error) {
	query := url.Values{}
	query.Set("bucket", bucket)
	query.Set("stats", "false")
	query.Set("format", "json")

	body, status, err := c.doGET(ctx, "bucket", c.adminPath+"/bucket", query)
	if err != nil {
		return nil, err
	}
	if status == http.StatusNotFound || bytes.Contains(body, []byte("NoSuchBucket")) {
		return nil, ErrBucketNotFound
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("rgw GET bucket %q failed with status %d: %s", bucket, status, truncateBody(body))
	}

	var info BucketInfo
	if err := json.Unmarshal(body, &info); err != nil {
		return nil, fmt.Errorf("decode rgw bucket %q response: %w", bucket, err)
	}
	if info.Bucket == "" {
		info.Bucket = bucket
	}
	return &info, nil
}

// ListBuckets retrieves all buckets and their zonegroups via paginated GET <adminPath>/bucket?stats=true.
func (c *AdminClient) ListBuckets(ctx context.Context, pageSize int) ([]BucketInfo, error) {
	if pageSize <= 0 {
		pageSize = DefaultSyncPageSize
	}

	var all []BucketInfo
	marker := ""
	const maxPages = 10000

	for page := 0; page < maxPages; page++ {
		query := url.Values{}
		query.Set("stats", "true")
		query.Set("format", "json")
		query.Set("max-entries", strconv.Itoa(pageSize))
		if marker != "" {
			query.Set("marker", marker)
		}

		body, status, err := c.doGET(ctx, "bucket_list", c.adminPath+"/bucket", query)
		if err != nil {
			return nil, err
		}
		if status != http.StatusOK {
			return nil, fmt.Errorf("rgw list buckets failed with status %d: %s", status, truncateBody(body))
		}

		trimmed := bytes.TrimSpace(body)
		if len(trimmed) == 0 {
			break
		}

		// Older Ceph releases or unpaginated responses return a top-level JSON array.
		if trimmed[0] == '[' {
			var batch []BucketInfo
			if err := json.Unmarshal(trimmed, &batch); err != nil {
				return nil, fmt.Errorf("decode rgw bucket list array: %w", err)
			}
			all = append(all, batch...)
			break
		}

		var p bucketListPage
		if err := json.Unmarshal(trimmed, &p); err != nil {
			return nil, fmt.Errorf("decode rgw bucket list page: %w", err)
		}
		all = append(all, p.Buckets...)

		if !p.Truncated || p.Marker == "" || p.Marker == marker {
			break
		}
		marker = p.Marker
	}

	return all, nil
}

// doGET executes a signed GET request across configured endpoints with round-robin
// selection and failover on network or 5xx errors.
func (c *AdminClient) doGET(ctx context.Context, operation, reqPath string, query url.Values) ([]byte, int, error) {
	n := len(c.endpoints)
	start := int(c.rrCounter.Add(1)-1) % n

	var lastErr error
	var lastStatus int
	var lastBody []byte

	for attempt := 0; attempt < n; attempt++ {
		ep := c.endpoints[(start+attempt)%n]
		reqURL := *ep
		reqURL.Path = joinURLPath(ep.Path, reqPath)
		reqURL.RawQuery = encodeCanonicalQuery(query)

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL.String(), nil)
		if err != nil {
			return nil, 0, fmt.Errorf("build request: %w", err)
		}
		req.Header.Set("Accept", "application/json")

		signAWSV4(req, c.accessKey, c.secretKey, c.region, "s3", nil, c.nowFunc().UTC())

		resp, err := c.httpClient.Do(req)
		if err != nil {
			rgwRequestsTotal.WithLabelValues(operation, "error").Inc()
			lastErr = err
			if ctx.Err() != nil {
				return nil, 0, ctx.Err()
			}
			continue
		}

		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 64<<20)) // 64 MiB cap
		resp.Body.Close()
		if readErr != nil {
			rgwRequestsTotal.WithLabelValues(operation, "error").Inc()
			lastErr = readErr
			continue
		}

		rgwRequestsTotal.WithLabelValues(operation, strconv.Itoa(resp.StatusCode)).Inc()

		if resp.StatusCode >= 500 && attempt < n-1 {
			lastStatus = resp.StatusCode
			lastBody = body
			lastErr = fmt.Errorf("endpoint %s returned HTTP %d", ep.Host, resp.StatusCode)
			continue
		}

		return body, resp.StatusCode, nil
	}

	if lastStatus != 0 {
		return lastBody, lastStatus, nil
	}
	return nil, 0, fmt.Errorf("all RGW endpoints failed: %w", lastErr)
}

func joinURLPath(basePath, suffix string) string {
	b := strings.TrimRight(basePath, "/")
	s := "/" + strings.TrimLeft(suffix, "/")
	return b + s
}

func truncateBody(b []byte) string {
	const maxLen = 256
	s := strings.TrimSpace(string(b))
	if len(s) > maxLen {
		return s[:maxLen] + "..."
	}
	return s
}

// signAWSV4 signs an HTTP request using AWS Signature Version 4.
func signAWSV4(req *http.Request, accessKey, secretKey, region, service string, payload []byte, now time.Time) {
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")
	payloadHash := sha256Hex(payload)

	host := req.Host
	if host == "" {
		host = req.URL.Host
		req.Host = host
	}

	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)

	canonicalURI := encodeCanonicalPath(req.URL.Path)
	canonicalQuery := encodeCanonicalQuery(req.URL.Query())

	canonicalHeaders := fmt.Sprintf("host:%s\nx-amz-content-sha256:%s\nx-amz-date:%s\n",
		strings.TrimSpace(host), payloadHash, amzDate)
	signedHeaders := "host;x-amz-content-sha256;x-amz-date"

	canonicalRequest := strings.Join([]string{
		req.Method,
		canonicalURI,
		canonicalQuery,
		canonicalHeaders,
		signedHeaders,
		payloadHash,
	}, "\n")

	credentialScope := fmt.Sprintf("%s/%s/%s/aws4_request", dateStamp, region, service)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		credentialScope,
		sha256Hex([]byte(canonicalRequest)),
	}, "\n")

	signingKey := deriveSigningKey(secretKey, dateStamp, region, service)
	signature := hex.EncodeToString(hmacSHA256(signingKey, []byte(stringToSign)))

	authHeader := fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		accessKey, credentialScope, signedHeaders, signature)
	req.Header.Set("Authorization", authHeader)
}

func deriveSigningKey(secretKey, dateStamp, region, service string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secretKey), []byte(dateStamp))
	kRegion := hmacSHA256(kDate, []byte(region))
	kService := hmacSHA256(kRegion, []byte(service))
	return hmacSHA256(kService, []byte("aws4_request"))
}

func hmacSHA256(key, data []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(data)
	return mac.Sum(nil)
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func encodeCanonicalPath(p string) string {
	if p == "" {
		return "/"
	}
	segments := strings.Split(p, "/")
	for i, seg := range segments {
		segments[i] = awsURIEncode(seg)
	}
	res := strings.Join(segments, "/")
	if !strings.HasPrefix(res, "/") {
		res = "/" + res
	}
	return res
}

func encodeCanonicalQuery(q url.Values) string {
	if len(q) == 0 {
		return ""
	}
	type kv struct{ k, v string }
	pairs := make([]kv, 0, len(q))
	for k, vals := range q {
		ek := awsURIEncode(k)
		if len(vals) == 0 {
			pairs = append(pairs, kv{ek, ""})
			continue
		}
		for _, v := range vals {
			pairs = append(pairs, kv{ek, awsURIEncode(v)})
		}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].k != pairs[j].k {
			return pairs[i].k < pairs[j].k
		}
		return pairs[i].v < pairs[j].v
	})
	var sb strings.Builder
	for i, pair := range pairs {
		if i > 0 {
			sb.WriteByte('&')
		}
		sb.WriteString(pair.k)
		sb.WriteByte('=')
		sb.WriteString(pair.v)
	}
	return sb.String()
}

// awsURIEncode percent-encodes bytes according to RFC 3986 as required by AWS SigV4.
func awsURIEncode(s string) string {
	var sb strings.Builder
	sb.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'A' && c <= 'Z') ||
			(c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == '~' {
			sb.WriteByte(c)
		} else {
			fmt.Fprintf(&sb, "%%%02X", c)
		}
	}
	return sb.String()
}
