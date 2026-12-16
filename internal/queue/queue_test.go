package queue

import (
	"encoding/json"
	"testing"

	"github.com/Nirvanjha2004/notification-engine/internal/model"
)

func TestRoutingKeyForChannel(t *testing.T) {
	cases := []struct {
		ch   model.Channel
		want string
	}{
		{model.ChannelEmail, "notify.email"},
		{model.ChannelSMS, "notify.sms"},
		{model.ChannelWebhook, "notify.webhook"},
	}

	for _, tc := range cases {
		if got := RoutingKeyForChannel(tc.ch); got != tc.want {
			t.Fatalf("RoutingKeyForChannel(%q) = %q, want %q", tc.ch, got, tc.want)
		}
	}
}

func TestJobJSONRoundTrip(t *testing.T) {
	in := Job{
		NotificationID: "ntf_01TEST",
		Channel:        model.ChannelWebhook,
		Recipient:      "https://example.com/hook",
		Subject:        "Payment",
		Body:           "Paid INR 2,500",
		Attempt:        1,
		MaxRetries:     5,
	}

	b, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out Job
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out != in {
		t.Fatalf("roundtrip mismatch: got %+v, want %+v", out, in)
	}
}
