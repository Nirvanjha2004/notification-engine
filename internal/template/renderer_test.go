package template

import (
	"strings"
	"testing"
)

func TestLocalRenderer_Render(t *testing.T) {
	r := NewLocalRenderer()

	t.Run("substitutes subject and body variables", func(t *testing.T) {
		subject, body, err := r.Render(
			"Payment Received - {{txn_id}}",
			"Hello {{ user_name }}, your payment of {{amount}} ({{txn_id}}) succeeded.",
			map[string]string{
				"user_name": "Rahul",
				"amount":    "INR 2,500",
				"txn_id":    "TXN_99812",
			},
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if subject != "Payment Received - TXN_99812" {
			t.Fatalf("unexpected subject: %q", subject)
		}
		wantBody := "Hello Rahul, your payment of INR 2,500 (TXN_99812) succeeded."
		if body != wantBody {
			t.Fatalf("got body %q, want %q", body, wantBody)
		}
	})

	t.Run("returns error when required variable is missing", func(t *testing.T) {
		_, _, err := r.Render("", "Hello {{name}}, OTP is {{code}}", map[string]string{"name": "Nirva"})
		if err == nil {
			t.Fatal("expected error for missing variable, got nil")
		}
		if !strings.Contains(err.Error(), "code") {
			t.Fatalf("expected error to mention 'code', got: %v", err)
		}
	})
}
