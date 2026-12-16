package entitlements

import (
	"apollosolutions/uplink-relay/cache"
	"apollosolutions/uplink-relay/config"
	"apollosolutions/uplink-relay/internal/util"
	"apollosolutions/uplink-relay/pinning"
	"apollosolutions/uplink-relay/uplink"
	"encoding/json"
	"log/slog"
	"time"
)

// Jwt struct
type Jwt struct {
	Jwt string `json:"jwt"`
}

type UplinkRouterEntitlements struct {
	ID              string  `json:"id"`
	Typename        string  `json:"__typename"`
	MinDelaySeconds float64 `json:"minDelaySeconds"`
	Entitlement     *Jwt    `json:"entitlement,omitempty"`
}

// UplinkLicenseResponse struct
type UplinkLicenseResponse struct {
	Data struct {
		RouterEntitlements UplinkRouterEntitlements `json:"routerEntitlements"`
	} `json:"data"`
}

// FetchRouterLicense fetches the router license for the specified graph.
func FetchRouterLicense(userConfig *config.Config, systemCache cache.Cache, logger *slog.Logger, graphRef string) error {
	supergraphConfig, err := config.FindSupergraphConfigFromGraphRef(graphRef, userConfig)
	if err != nil {
		return err
	}

	if supergraphConfig.OfflineLicense != "" {
		return pinning.PinOfflineLicense(userConfig, logger, systemCache, supergraphConfig.LaunchID, graphRef)
	}

	variables := map[string]interface{}{
		"apiKey":    supergraphConfig.ApolloKey,
		"graph_ref": graphRef,
		"ifAfterId": "",
	}

	query := `query LicenseQuery($apiKey: String!, $graph_ref: String!, $ifAfterId: ID) {
			routerEntitlements(ifAfterId: $ifAfterId, apiKey: $apiKey, ref: $graph_ref) {
					__typename
					... on RouterEntitlementsResult {
							id
							minDelaySeconds
							entitlement {
									jwt
							}
					}
					... on Unchanged {
							id
							minDelaySeconds
					}
					... on FetchError {
							code
							message
					}
			}
		}`

	operationName := "LicenseQuery"

	resp, err := util.UplinkRequest(userConfig, logger, query, variables, operationName)
	if err != nil {
		return err
	}

	// Unmarshal the response body into the LicenseQueryResponse struct
	var response UplinkLicenseResponse
	err = json.Unmarshal(resp, &response)
	if err != nil {
		return err
	}

	expiration, err := time.Parse(time.RFC3339, response.Data.RouterEntitlements.ID)
	if err != nil {
		logger.Error("Failed to parse license expiration", "graphRef", supergraphConfig.GraphRef, "err", err)
		return err
	}

	if userConfig.Cache.Enabled != nil && *userConfig.Cache.Enabled {
		// Cache the license
		return CacheLicense(systemCache, logger, graphRef, response.Data.RouterEntitlements.Entitlement.Jwt, expiration, response.Data.RouterEntitlements.ID, userConfig.Cache.Duration, "")
	}
	return nil
}

// rawID is the upstream id, stored verbatim so cache hits return exactly the id
// upstream assigned. expiration is the parsed form of rawID.
func CacheLicense(systemCache cache.Cache, logger *slog.Logger, graphRef string, entitlementJWT string, expiration time.Time, rawID string, duration int, ifAfterId string) error {
	cacheKey := cache.DefaultCacheKey(graphRef, uplink.LicenseQuery)

	// An "Unchanged" response carries no JWT. Don't let it replace a cached
	// license; just refresh the existing entry's expiration.
	if entitlementJWT == "" {
		if existing, ok := systemCache.Get(cacheKey); ok {
			return systemCache.Set(cacheKey, string(existing), duration)
		}
		return nil
	}

	cacheItem := cache.CacheItem{
		ID:           rawID,
		Content:      []byte(entitlementJWT),
		Hash:         util.HashString(entitlementJWT),
		LastModified: time.Now(),
		Expiration:   expiration,
	}

	cacheBytes, err := json.Marshal(cacheItem)
	if err != nil {
		logger.Error("Failed to marshal license", "graphRef", graphRef, "err", err)
		return err
	}
	logger.Debug("Caching entitlement", "graphRef", graphRef, "iaid", ifAfterId, "id", rawID, "jwt", entitlementJWT)

	// Keep an indefinite copy of the last known good license so it can be
	// served if the regular entry expires and upstream is unavailable.
	if err := systemCache.Set(cache.StaleCacheKey(graphRef, uplink.LicenseQuery), string(cacheBytes[:]), -1); err != nil {
		logger.Warn("Failed to store last known good license", "graphRef", graphRef, "err", err)
	}

	// Store every response under the same key regardless of the request's
	// ifAfterId, so that Router polls hit one entry.
	return systemCache.Set(cacheKey, string(cacheBytes[:]), duration)
}
