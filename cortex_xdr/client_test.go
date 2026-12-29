package usp_cortex_xdr

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/usp-adapters/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testClientOptions returns ClientOptions wired for a sink (no real LimaCharlie
// connection) with the logging callbacks pointed at the test log.
func testClientOptions(t *testing.T) uspclient.ClientOptions {
	t.Helper()
	return uspclient.ClientOptions{
		Identity: uspclient.Identity{
			Oid:             "11111111-1111-1111-1111-111111111111",
			InstallationKey: "test-installation-key",
		},
		Platform:     "json",
		TestSinkMode: true,
		DebugLog:     func(msg string) { t.Logf("DBG: %s", msg) },
		OnWarning:    func(msg string) { t.Logf("WRN: %s", msg) },
		OnError:      func(err error) { t.Logf("ERR: %v", err) },
	}
}

func validConfig(t *testing.T) CortexXDRConfig {
	return CortexXDRConfig{
		ClientOptions: testClientOptions(t),
		FQDN:          "api-example.xdr.us.paloaltonetworks.com",
		APIKeyID:      "12",
		APIKey:        "secret",
	}
}

func boolPtr(b bool) *bool { return &b }

func TestValidate(t *testing.T) {
	t.Run("requires fqdn or base_url", func(t *testing.T) {
		c := validConfig(t)
		c.FQDN = ""
		assert.Error(t, c.Validate())
		c.BaseURL = "https://cortex.example.com"
		assert.NoError(t, c.Validate())
	})

	t.Run("requires api_key_id", func(t *testing.T) {
		c := validConfig(t)
		c.APIKeyID = ""
		assert.Error(t, c.Validate())
	})

	t.Run("requires api_key", func(t *testing.T) {
		c := validConfig(t)
		c.APIKey = ""
		assert.Error(t, c.Validate())
	})

	t.Run("rejects an unknown key_type", func(t *testing.T) {
		c := validConfig(t)
		c.KeyType = "ultra"
		assert.Error(t, c.Validate())
	})

	t.Run("normalizes key_type", func(t *testing.T) {
		c := validConfig(t)
		c.KeyType = " Standard "
		require.NoError(t, c.Validate())
		assert.Equal(t, KeyTypeStandard, c.KeyType)
	})

	t.Run("applies defaults", func(t *testing.T) {
		c := validConfig(t)
		require.NoError(t, c.Validate())
		assert.Equal(t, KeyTypeAdvanced, c.KeyType)
		assert.Equal(t, defaultPollInterval, c.PollInterval)
		assert.Equal(t, defaultInitialLookback, c.InitialLookback)
		assert.Equal(t, defaultOverlap, c.Overlap)
		assert.Equal(t, defaultMaxPages, c.MaxPages)
		assert.Equal(t, defaultDedupeTTL, c.DedupeTTL)
		assert.Equal(t, defaultMaxRetryAttempts, c.MaxRetryAttempts)
	})

	t.Run("default feeds are alerts, incidents and management audit", func(t *testing.T) {
		c := validConfig(t)
		require.NoError(t, c.Validate())
		var names []string
		for _, f := range c.feeds() {
			names = append(names, f.Name)
		}
		assert.Equal(t, []string{FeedAlerts, FeedIncidents, FeedManagementAudit}, names)
	})

	t.Run("feeds can be toggled individually", func(t *testing.T) {
		c := validConfig(t)
		c.CollectIncidents = boolPtr(false)
		c.CollectAgentAudit = boolPtr(true)
		require.NoError(t, c.Validate())
		var names []string
		for _, f := range c.feeds() {
			names = append(names, f.Name)
		}
		assert.Equal(t, []string{FeedAlerts, FeedManagementAudit, FeedAgentAudit}, names)
	})

	t.Run("rejects a config with every feed disabled", func(t *testing.T) {
		c := validConfig(t)
		c.CollectAlerts = boolPtr(false)
		c.CollectIncidents = boolPtr(false)
		c.CollectManagementAudit = boolPtr(false)
		assert.Error(t, c.Validate())
	})
}

func TestResolveBaseURL(t *testing.T) {
	for in, want := range map[string]string{
		"api-x.xdr.us.paloaltonetworks.com":          "https://api-x.xdr.us.paloaltonetworks.com",
		"https://api-x.xdr.us.paloaltonetworks.com/": "https://api-x.xdr.us.paloaltonetworks.com",
		"  api-x.xdr.eu.paloaltonetworks.com  ":      "https://api-x.xdr.eu.paloaltonetworks.com",
	} {
		assert.Equal(t, want, resolveBaseURL(CortexXDRConfig{FQDN: in}), in)
	}
	assert.Equal(t, "http://127.0.0.1:8080",
		resolveBaseURL(CortexXDRConfig{FQDN: "ignored", BaseURL: "http://127.0.0.1:8080/"}))
}

func TestAuthHeaders(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_123)

	t.Run("standard key sends the key verbatim", func(t *testing.T) {
		h := authHeaders(KeyTypeStandard, "7", "k3y", now)
		assert.Equal(t, map[string]string{"x-xdr-auth-id": "7", "Authorization": "k3y"}, h)
	})

	t.Run("advanced key signs key+nonce+timestamp", func(t *testing.T) {
		h := authHeaders(KeyTypeAdvanced, "7", "k3y", now)
		assert.Equal(t, "7", h["x-xdr-auth-id"])
		// Cortex expects whole-second precision expressed in milliseconds.
		assert.Equal(t, "1700000000000", h["x-xdr-timestamp"])
		require.Len(t, h["x-xdr-nonce"], 64)
		sum := sha256.Sum256([]byte("k3y" + h["x-xdr-nonce"] + h["x-xdr-timestamp"]))
		assert.Equal(t, hex.EncodeToString(sum[:]), h["Authorization"])
	})

	t.Run("nonces are not reused", func(t *testing.T) {
		a := authHeaders(KeyTypeAdvanced, "7", "k", now)["x-xdr-nonce"]
		b := authHeaders(KeyTypeAdvanced, "7", "k", now)["x-xdr-nonce"]
		assert.NotEqual(t, a, b)
	})
}

func TestToEpochMs(t *testing.T) {
	cases := []struct {
		in   interface{}
		want int64
		ok   bool
	}{
		{float64(1700000000123), 1700000000123, true},
		{float64(1700000000), 1700000000000, true}, // seconds are scaled
		{"1700000000123", 1700000000123, true},
		{"nope", 0, false},
		{nil, 0, false},
		{float64(0), 0, false},
	}
	for _, c := range cases {
		got, ok := toEpochMs(c.in)
		assert.Equal(t, c.ok, ok, "%v", c.in)
		assert.Equal(t, c.want, got, "%v", c.in)
	}
}

func TestRecordID(t *testing.T) {
	t.Run("uses id fields", func(t *testing.T) {
		assert.Equal(t, "42", recordID(alertsFeed, utils.Dict{"alert_id": float64(42)}))
		assert.Equal(t, "7|1700000000000",
			recordID(incidentsFeed, utils.Dict{"incident_id": "7", "modification_time": float64(1700000000000)}))
	})

	t.Run("falls back to a stable content hash", func(t *testing.T) {
		a := utils.Dict{"TIMESTAMP": float64(1), "DESCRIPTION": "x"}
		b := utils.Dict{"DESCRIPTION": "x", "TIMESTAMP": float64(1)}
		idA := recordID(agentAuditFeed, a)
		assert.Contains(t, idA, "sha256:")
		assert.Equal(t, idA, recordID(agentAuditFeed, b), "key order must not matter")
		assert.NotEqual(t, idA, recordID(agentAuditFeed, utils.Dict{"TIMESTAMP": float64(2)}))
	})
}

func TestExtractItems(t *testing.T) {
	items, err := extractItems([]byte(`{"reply":{"total_count":2,"alerts":[{"alert_id":"1"},{"alert_id":"2"}]}}`), "alerts")
	require.NoError(t, err)
	assert.Len(t, items, 2)

	items, err = extractItems([]byte(`{"reply":{"total_count":0,"alerts":[]}}`), "alerts")
	require.NoError(t, err)
	assert.Empty(t, items)

	items, err = extractItems([]byte(`{"reply":{"total_count":0}}`), "alerts")
	require.NoError(t, err)
	assert.Empty(t, items)

	_, err = extractItems([]byte(`{"err_code":500}`), "alerts")
	assert.Error(t, err)

	_, err = extractItems([]byte(`not json`), "alerts")
	assert.Error(t, err)
}
