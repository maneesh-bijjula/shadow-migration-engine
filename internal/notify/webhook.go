package notify

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/maneesh-bijjula/shadow-migration-engine/internal/config"
	"github.com/maneesh-bijjula/shadow-migration-engine/internal/store"
)

type Dispatcher struct {
	cfg    config.Config
	store  *store.Store
	client *http.Client
}

func NewDispatcher(cfg config.Config, st *store.Store) *Dispatcher {
	return &Dispatcher{
		cfg:    cfg,
		store:  st,
		client: &http.Client{Timeout: 4 * time.Second},
	}
}

func Sign(secret, ts, body string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(ts + "." + body))
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// Emit signs and dispatches a migration lifecycle alert webhook (circuit-breaker trips,
// cutover advances, checksum failures) and records the signed delivery audit row.
func (d *Dispatcher) Emit(ctx context.Context, eventType string, payload map[string]any) store.WebhookDelivery {
	ts := strconv.FormatInt(time.Now().UTC().Unix(), 10)
	envelope := map[string]any{
		"event_type": eventType,
		"timestamp":  ts,
		"data":       payload,
	}
	raw, _ := json.Marshal(envelope)
	sig := Sign(d.cfg.AlertWebhookSecret, ts, string(raw))

	target := d.cfg.AlertWebhookURL
	if target == "" {
		target = "internal://alert-sink"
	}

	status := "delivered"
	lastErr := ""
	attempts := 1

	if d.cfg.AlertWebhookURL != "" {
		status = "failed"
		for attempt := 1; attempt <= 2; attempt++ {
			attempts = attempt
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.cfg.AlertWebhookURL, bytes.NewReader(raw))
			if err != nil {
				lastErr = err.Error()
				break
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Migration-Signature", sig)
			req.Header.Set("X-Migration-Timestamp", ts)
			req.Header.Set("X-Event-Type", eventType)
			resp, err := d.client.Do(req)
			if err == nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
				_ = resp.Body.Close()
				status = "delivered"
				lastErr = ""
				break
			}
			if resp != nil {
				lastErr = fmt.Sprintf("HTTP %d", resp.StatusCode)
				_ = resp.Body.Close()
			} else if err != nil {
				lastErr = err.Error()
			}
		}
	}

	del := store.WebhookDelivery{
		ID:              store.NewID("wh"),
		EventType:       eventType,
		TargetURL:       target,
		SignatureSHA256: sig,
		PayloadJSON:     string(raw),
		Status:          status,
		Attempts:        attempts,
		LastError:       lastErr,
		CreatedAt:       time.Now().UTC().Format(time.RFC3339Nano),
	}
	_ = d.store.RecordWebhookDelivery(ctx, del)
	return del
}
