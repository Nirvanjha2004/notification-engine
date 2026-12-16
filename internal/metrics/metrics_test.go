package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRegistry_RecordsAndExposesPrometheusMetrics(t *testing.T) {
	m := NewRegistry()

	m.IncIngested("webhook", false)
	m.IncIngested("webhook", true)
	m.IncDelivered("webhook", "delivered")
	m.IncRetry("webhook")
	m.ObserveDeliveryDuration("webhook", 45*time.Millisecond)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", rec.Code)
	}

	body := rec.Body.String()
	requiredMetrics := []string{
		`notifications_ingested_total{channel="webhook",deduplicated="false"} 1`,
		`notifications_ingested_total{channel="webhook",deduplicated="true"} 1`,
		`notifications_delivered_total{channel="webhook",status="delivered"} 1`,
		`notification_retries_total{channel="webhook"} 1`,
		`delivery_duration_seconds_count{channel="webhook"} 1`,
	}

	for _, want := range requiredMetrics {
		if !strings.Contains(body, want) {
			t.Fatalf("expected /metrics output to contain %q\nfull body:\n%s", want, body)
		}
	}
}
