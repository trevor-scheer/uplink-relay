package proxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"apollosolutions/uplink-relay/cache"
	"apollosolutions/uplink-relay/config"
	"apollosolutions/uplink-relay/entitlements"
	"apollosolutions/uplink-relay/logger"
	"apollosolutions/uplink-relay/schema"
	"apollosolutions/uplink-relay/uplink"
)

const (
	supergraphID = "2024-02-09T19:34:43.322688000Z"
	licenseID    = "2024-08-02T12:00:00Z"
)

func supergraphPoll(ifAfterId string) string {
	v := "null"
	if ifAfterId != "" {
		v = fmt.Sprintf("%q", ifAfterId)
	}
	return fmt.Sprintf(`{"operationName":"SupergraphSdlQuery","query":"query SupergraphSdlQuery { routerConfig { id } }","variables":{"apiKey":"key","graph_ref":"graph@local","ifAfterId":%s}}`, v)
}

func licensePoll(ifAfterId string) string {
	v := "null"
	if ifAfterId != "" {
		v = fmt.Sprintf("%q", ifAfterId)
	}
	return fmt.Sprintf(`{"operationName":"LicenseQuery","query":"query LicenseQuery { routerEntitlements { id } }","variables":{"apiKey":"key","graph_ref":"graph@local","ifAfterId":%s}}`, v)
}

type relayFixture struct {
	cache    cache.Cache
	config   *config.Config
	handler  http.HandlerFunc
	upstream *httptest.Server
	calls    atomic.Int32
	down     atomic.Bool
	status   atomic.Int32
}

func newRelayFixture(t *testing.T, duration int) *relayFixture {
	f := &relayFixture{cache: cache.NewMemoryCache(1000)}
	f.upstream = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.calls.Add(1)
		if f.down.Load() {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		var req struct {
			OperationName string `json:"operationName"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.OperationName == uplink.LicenseQuery {
			_, _ = w.Write([]byte(licenseResponse))
			return
		}
		_, _ = w.Write([]byte(supergraphResponse))
	}))
	t.Cleanup(f.upstream.Close)

	enabled := true
	f.config = &config.Config{
		Uplink:      config.UplinkConfig{URLs: []string{f.upstream.URL}},
		Cache:       config.CacheConfig{Enabled: &enabled, Duration: duration},
		Supergraphs: []config.SupergraphConfig{{GraphRef: "graph@local"}},
	}
	debug := false
	log := logger.MakeLogger(&debug)
	f.handler = RelayHandler(f.config, f.cache, uplink.NewRoundRobinSelector([]string{f.upstream.URL}), &http.Client{}, log)
	return f
}

func (f *relayFixture) post(body string) *httptest.ResponseRecorder {
	rr := httptest.NewRecorder()
	f.handler.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body)))
	return rr
}

func decodeSupergraph(t *testing.T, rr *httptest.ResponseRecorder) schema.UplinkRouterConfig {
	t.Helper()
	var resp schema.UplinkSupergraphSdlResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode supergraph response %q: %v", rr.Body.String(), err)
	}
	return resp.Data.RouterConfig
}

func decodeLicense(t *testing.T, rr *httptest.ResponseRecorder) entitlements.UplinkRouterEntitlements {
	t.Helper()
	var resp entitlements.UplinkLicenseResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode license response %q: %v", rr.Body.String(), err)
	}
	return resp.Data.RouterEntitlements
}

// Polls with changing ifAfterId values must all hit the same cache entry, and
// cache hits must return the upstream version id rather than the current time.
func TestSupergraphPollsHitOneCacheEntryAndKeepUpstreamID(t *testing.T) {
	f := newRelayFixture(t, -1)

	first := decodeSupergraph(t, f.post(supergraphPoll("")))
	if first.ID != supergraphID || first.SupergraphSdl != "mock supergraph sdl" {
		t.Fatalf("unexpected first response: %+v", first)
	}

	for i, ifAfterId := range []string{supergraphID, "2024-02-09T19:34:43Z", "something-else", ""} {
		rr := f.post(supergraphPoll(ifAfterId))
		if rr.Header().Get("X-Cache-Hit") != "true" {
			t.Errorf("poll %d (ifAfterId %q): expected cache hit", i, ifAfterId)
		}
		got := decodeSupergraph(t, rr)
		if got.ID != supergraphID {
			t.Errorf("poll %d: id = %q, want upstream id %q", i, got.ID, supergraphID)
		}
		switch ifAfterId {
		case supergraphID:
			if got.Typename != "Unchanged" || got.SupergraphSdl != "" {
				t.Errorf("poll %d: matching ifAfterId should be Unchanged, got %+v", i, got)
			}
		default:
			if got.Typename != "RouterConfigResult" || got.SupergraphSdl != "mock supergraph sdl" {
				t.Errorf("poll %d: different ifAfterId should return the SDL, got %+v", i, got)
			}
		}
	}
	if n := f.calls.Load(); n != 1 {
		t.Errorf("upstream called %d times, want 1", n)
	}
}

func TestLicensePollsHitOneCacheEntry(t *testing.T) {
	f := newRelayFixture(t, -1)

	first := decodeLicense(t, f.post(licensePoll("")))
	if first.ID != licenseID || first.Entitlement == nil || first.Entitlement.Jwt != "bob" {
		t.Fatalf("unexpected first response: %+v", first)
	}

	rr := f.post(licensePoll(licenseID))
	got := decodeLicense(t, rr)
	if rr.Header().Get("X-Cache-Hit") != "true" || got.Typename != "Unchanged" || got.Entitlement != nil || got.ID != licenseID {
		t.Errorf("matching ifAfterId: hit=%q, got %+v", rr.Header().Get("X-Cache-Hit"), got)
	}

	rr = f.post(licensePoll("older-id"))
	got = decodeLicense(t, rr)
	if rr.Header().Get("X-Cache-Hit") != "true" || got.Typename != "RouterEntitlementsResult" || got.Entitlement == nil || got.Entitlement.Jwt != "bob" {
		t.Errorf("different ifAfterId: hit=%q, got %+v", rr.Header().Get("X-Cache-Hit"), got)
	}

	if n := f.calls.Load(); n != 1 {
		t.Errorf("upstream called %d times, want 1", n)
	}
}

// An Unchanged response from upstream must not wipe the cached SDL.
func TestUnchangedUpstreamResponseKeepsCachedSchema(t *testing.T) {
	c := cache.NewMemoryCache(10)
	debug := false
	log := logger.MakeLogger(&debug)
	if err := schema.CacheSchema(c, log, "graph@local", "sdl", supergraphID, "", -1); err != nil {
		t.Fatal(err)
	}
	if err := schema.CacheSchema(c, log, "graph@local", "", supergraphID, supergraphID, -1); err != nil {
		t.Fatal(err)
	}
	raw, ok := c.Get(cache.DefaultCacheKey("graph@local", uplink.SupergraphQuery))
	if !ok {
		t.Fatal("cached schema missing")
	}
	var item cache.CacheItem
	_ = json.Unmarshal(raw, &item)
	if string(item.Content) != "sdl" || item.ID != supergraphID {
		t.Errorf("cached item = %+v, want sdl with id %s", item, supergraphID)
	}
}

func expireEntry(t *testing.T, c cache.Cache, key string) {
	t.Helper()
	raw, ok := c.Get(key)
	if !ok {
		t.Fatalf("entry %s missing", key)
	}
	if err := c.Set(key, string(raw), -2); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.Get(key); ok {
		t.Fatalf("entry %s did not expire", key)
	}
}

// When the cached entry has expired and upstream fails, serve the last known
// good supergraph and license instead of an error.
func TestServesLastKnownGoodWhenUpstreamFails(t *testing.T) {
	f := newRelayFixture(t, 60)

	f.post(supergraphPoll(""))
	f.post(licensePoll(""))

	expireEntry(t, f.cache, cache.DefaultCacheKey("graph@local", uplink.SupergraphQuery))
	expireEntry(t, f.cache, cache.DefaultCacheKey("graph@local", uplink.LicenseQuery))
	f.down.Store(true)

	rr := f.post(supergraphPoll(supergraphID))
	got := decodeSupergraph(t, rr)
	if rr.Code != http.StatusOK || rr.Header().Get("X-Cache-Stale") != "true" {
		t.Errorf("supergraph: status %d stale=%q body=%q", rr.Code, rr.Header().Get("X-Cache-Stale"), rr.Body.String())
	}
	if got.ID != supergraphID || got.Typename != "Unchanged" {
		t.Errorf("supergraph stale response = %+v", got)
	}

	rr = f.post(supergraphPoll(""))
	got = decodeSupergraph(t, rr)
	if rr.Code != http.StatusOK || got.Typename != "RouterConfigResult" || got.SupergraphSdl != "mock supergraph sdl" || got.ID != supergraphID {
		t.Errorf("supergraph stale response for new router = %+v (status %d)", got, rr.Code)
	}

	rr = f.post(licensePoll(""))
	lic := decodeLicense(t, rr)
	if rr.Code != http.StatusOK || rr.Header().Get("X-Cache-Stale") != "true" || lic.Entitlement == nil || lic.Entitlement.Jwt != "bob" || lic.ID != licenseID {
		t.Errorf("license stale response: status %d stale=%q body=%q", rr.Code, rr.Header().Get("X-Cache-Stale"), rr.Body.String())
	}
}

// An unreachable upstream (connection error) must also fall back to stale.
func TestServesLastKnownGoodWhenUpstreamUnreachable(t *testing.T) {
	f := newRelayFixture(t, 60)
	f.post(supergraphPoll(""))
	// Let the live entry expire but keep the last known good copy.
	expireEntry(t, f.cache, cache.DefaultCacheKey("graph@local", uplink.SupergraphQuery))
	f.upstream.Close()
	rr := f.post(supergraphPoll(""))
	if rr.Code != http.StatusOK || rr.Header().Get("X-Cache-Stale") != "true" {
		t.Errorf("unreachable upstream: status %d stale=%q body=%q", rr.Code, rr.Header().Get("X-Cache-Stale"), rr.Body.String())
	}
}

// With nothing cached, an upstream failure is still an error.
func TestUpstreamFailureWithoutCacheReturnsError(t *testing.T) {
	f := newRelayFixture(t, -1)
	f.down.Store(true)
	rr := f.post(supergraphPoll(""))
	if rr.Code != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500; body=%q", rr.Code, rr.Body.String())
	}
}
