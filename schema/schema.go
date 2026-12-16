package schema

import (
	"apollosolutions/uplink-relay/cache"
	"apollosolutions/uplink-relay/config"
	"apollosolutions/uplink-relay/internal/util"
	"apollosolutions/uplink-relay/pinning"
	"apollosolutions/uplink-relay/uplink"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"
)

// UplinkRouterConfig struct
type UplinkRouterConfig struct {
	Typename        string  `json:"__typename"`
	ID              string  `json:"id"`
	SupergraphSdl   string  `json:"supergraphSdl,omitempty"`
	MinDelaySeconds float64 `json:"minDelaySeconds"`
}

// SupergraphSdlQueryResponse struct
type UplinkSupergraphSdlResponse struct {
	Data struct {
		RouterConfig UplinkRouterConfig `json:"routerConfig"`
	} `json:"data"`
}

func FetchSchema(userConfig *config.Config, systemCache cache.Cache, logger *slog.Logger, graphRef string) error {
	supergraphConfig, err := config.FindSupergraphConfigFromGraphRef(graphRef, userConfig)
	if err != nil {
		return err
	}

	if supergraphConfig.LaunchID != "" {
		return pinning.PinLaunchID(userConfig, logger, systemCache, supergraphConfig.LaunchID, graphRef)
	}

	variables := map[string]interface{}{
		"apiKey":    supergraphConfig.ApolloKey,
		"graph_ref": graphRef,
		"ifAfterId": "",
	}

	query := `query SupergraphSdlQuery($apiKey: String!, $graph_ref: String!, $ifAfterId: ID) {
					routerConfig(ref: $graph_ref, apiKey: $apiKey, ifAfterId: $ifAfterId) {
							__typename
							... on RouterConfigResult {
									id
									supergraphSdl: supergraphSDL
									minDelaySeconds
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

	operationName := "SupergraphSdlQuery"

	resp, err := util.UplinkRequest(userConfig, logger, query, variables, operationName)
	if err != nil {
		return err
	}

	// Log the raw response body
	logger.Debug("Raw response body", "body", resp)

	// Decode the response body
	var response UplinkSupergraphSdlResponse
	decodeErr := json.Unmarshal(resp, &response)
	if decodeErr != nil {
		return fmt.Errorf("failed to decode response body: %w", decodeErr)
	}
	if userConfig.Cache.Enabled != nil && *userConfig.Cache.Enabled {
		// Cache the schema
		return CacheSchema(systemCache, logger, graphRef, response.Data.RouterConfig.SupergraphSdl, response.Data.RouterConfig.ID, "", userConfig.Cache.Duration)
	}
	// Return the response
	return nil
}

// id is the upstream version id, stored verbatim so cache hits return exactly
// the id upstream assigned.
func CacheSchema(systemCache cache.Cache, logger *slog.Logger, graphRef string, schema string, id string, ifAfterID string, duration int) error {
	cacheKey := cache.DefaultCacheKey(graphRef, uplink.SupergraphQuery)

	// An "Unchanged" response carries no SDL. Don't let it replace a cached
	// supergraph; just refresh the existing entry's expiration.
	if schema == "" {
		if existing, ok := systemCache.Get(cacheKey); ok {
			return systemCache.Set(cacheKey, string(existing), duration)
		}
		return nil
	}

	cacheItem := cache.CacheItem{
		ID:           id,
		Hash:         util.HashString(schema),
		Expiration:   cache.ExpirationTime(duration),
		LastModified: time.Now(),
		Content:      []byte(schema),
	}
	cacheBytes, err := json.Marshal(cacheItem)
	if err != nil {
		return err
	}

	// Keep an indefinite copy of the last known good supergraph so it can be
	// served if the regular entry expires and upstream is unavailable.
	if err := systemCache.Set(cache.StaleCacheKey(graphRef, uplink.SupergraphQuery), string(cacheBytes[:]), -1); err != nil {
		logger.Warn("Failed to store last known good schema", "graphRef", graphRef, "err", err)
	}

	// Store every response under the same key regardless of the request's
	// ifAfterId, so that Router polls hit one entry instead of creating a new
	// entry per ifAfterId.
	logger.Debug("Caching schema", "graphRef", graphRef, "cacheKey", cacheKey)
	return systemCache.Set(cacheKey, string(cacheBytes[:]), duration)
}
