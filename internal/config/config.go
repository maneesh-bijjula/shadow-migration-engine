package config

import (
	"os"
	"strconv"
	"strings"
)

type Config struct {
	Port              int
	DatabaseURL       string
	DataDir           string
	LegacyUpstreamURL string
	ModernUpstreamURL string
	GenericLegacyURL  string
	GenericModernURL  string
	AdminAPIKey       string
	AllowedOrigins    []string
	ShadowWorkers     int
	ShadowQueueSize   int
	ShadowTimeoutMS    int
	UpstreamTimeoutMS  int
	SeedDemoTraffic    bool
	AlertWebhookURL    string
	AlertWebhookSecret string
}

func Load() Config {
	return Config{
		Port:               getInt("PORT", 8080),
		DatabaseURL:        getString("DATABASE_URL", "sqlite://./data/migration.db"),
		DataDir:            getString("DATA_DIR", "./data"),
		LegacyUpstreamURL:  strings.TrimRight(strings.TrimSpace(os.Getenv("LEGACY_UPSTREAM_URL")), "/"),
		ModernUpstreamURL:  strings.TrimRight(strings.TrimSpace(os.Getenv("MODERN_UPSTREAM_URL")), "/"),
		GenericLegacyURL:   strings.TrimRight(strings.TrimSpace(os.Getenv("GENERIC_LEGACY_URL")), "/"),
		GenericModernURL:   strings.TrimRight(strings.TrimSpace(os.Getenv("GENERIC_MODERN_URL")), "/"),
		AdminAPIKey:        strings.TrimSpace(os.Getenv("ADMIN_API_KEY")),
		AllowedOrigins:     splitCSV(os.Getenv("ALLOWED_ORIGINS")),
		ShadowWorkers:      getInt("SHADOW_WORKERS", 8),
		ShadowQueueSize:    getInt("SHADOW_QUEUE_SIZE", 1024),
		ShadowTimeoutMS:    getInt("SHADOW_TIMEOUT_MS", 2500),
		UpstreamTimeoutMS:  getInt("UPSTREAM_TIMEOUT_MS", 5000),
		SeedDemoTraffic:    getBool("SEED_DEMO_TRAFFIC", true),
		AlertWebhookURL:    strings.TrimSpace(os.Getenv("ALERT_WEBHOOK_URL")),
		AlertWebhookSecret: getString("ALERT_WEBHOOK_SECRET", "migration-alert-hmac-secret"),
	}
}

func getBool(key string, def bool) bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	if v == "" {
		return def
	}
	return v == "1" || v == "true" || v == "yes"
}

func getString(key, def string) string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	return v
}

func getInt(key string, def int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def
	}
	return n
}

func splitCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}
