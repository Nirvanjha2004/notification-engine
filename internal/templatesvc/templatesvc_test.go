package templatesvc

import (
	"context"
	"net"
	"testing"

	"github.com/Nirvanjha2004/notification-engine/internal/model"
	"github.com/Nirvanjha2004/notification-engine/internal/repository"
	"github.com/Nirvanjha2004/notification-engine/internal/template"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type stubTemplateStore struct {
	templates map[string]*model.Template
}

func (s *stubTemplateStore) UpsertTemplate(_ context.Context, t *model.Template) (*model.Template, error) {
	s.templates[t.ID] = t
	return t, nil
}

func (s *stubTemplateStore) GetTemplateByID(_ context.Context, id string) (*model.Template, error) {
	t, ok := s.templates[id]
	if !ok {
		return nil, repository.ErrNotFound
	}
	return t, nil
}

func (s *stubTemplateStore) ListTemplates(_ context.Context) ([]model.Template, error) {
	return nil, nil
}

func TestGRPCTemplateService_RenderTemplate(t *testing.T) {
	store := &stubTemplateStore{
		templates: map[string]*model.Template{
			"otp_email_v1": {
				ID:              "otp_email_v1",
				Name:            "OTP Email",
				Channel:         model.ChannelEmail,
				SubjectTemplate: "Your OTP Code: {{code}}",
				BodyTemplate:    "Hello {{name}}, your OTP is {{code}}.",
			},
		},
	}

	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer()
	RegisterTemplateServiceServer(srv, NewServer(store, template.NewLocalRenderer()))

	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() { srv.Stop() })

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial bufconn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	client := NewClient(conn)

	t.Run("renders template over gRPC", func(t *testing.T) {
		resp, err := client.RenderTemplate(context.Background(), &RenderTemplateRequest{
			TemplateID: "otp_email_v1",
			Channel:    "email",
			Variables:  map[string]string{"name": "Nirva", "code": "482910"},
		})
		if err != nil {
			t.Fatalf("RenderTemplate failed: %v", err)
		}
		if resp.Subject != "Your OTP Code: 482910" {
			t.Fatalf("subject = %q, want %q", resp.Subject, "Your OTP Code: 482910")
		}
		if resp.Body != "Hello Nirva, your OTP is 482910." {
			t.Fatalf("body = %q, want %q", resp.Body, "Hello Nirva, your OTP is 482910.")
		}
	})

	t.Run("returns NotFound for unknown template", func(t *testing.T) {
		_, err := client.RenderTemplate(context.Background(), &RenderTemplateRequest{
			TemplateID: "missing_tpl",
			Channel:    "email",
		})
		if status.Code(err) != codes.NotFound {
			t.Fatalf("code = %v, want NotFound", status.Code(err))
		}
	})

	t.Run("returns InvalidArgument on channel mismatch", func(t *testing.T) {
		_, err := client.RenderTemplate(context.Background(), &RenderTemplateRequest{
			TemplateID: "otp_email_v1",
			Channel:    "sms",
			Variables:  map[string]string{"name": "Nirva", "code": "482910"},
		})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("code = %v, want InvalidArgument", status.Code(err))
		}
	})

	t.Run("returns InvalidArgument on missing variable", func(t *testing.T) {
		_, err := client.RenderTemplate(context.Background(), &RenderTemplateRequest{
			TemplateID: "otp_email_v1",
			Channel:    "email",
			Variables:  map[string]string{"name": "Nirva"},
		})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("code = %v, want InvalidArgument", status.Code(err))
		}
	})
}
