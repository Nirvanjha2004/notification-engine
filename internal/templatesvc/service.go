package templatesvc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/Nirvanjha2004/notification-engine/internal/model"
	"github.com/Nirvanjha2004/notification-engine/internal/repository"
	"github.com/Nirvanjha2004/notification-engine/internal/template"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/status"
)

const jsonCodecName = "json"

type jsonCodec struct{}

func (jsonCodec) Marshal(v any) ([]byte, error)   { return json.Marshal(v) }
func (jsonCodec) Unmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }
func (jsonCodec) Name() string                    { return jsonCodecName }

func init() {
	encoding.RegisterCodec(jsonCodec{})
}

// RenderTemplateRequest mirrors proto/template/v1/template.proto.
type RenderTemplateRequest struct {
	TemplateID string            `json:"template_id"`
	Channel    string            `json:"channel"`
	Variables  map[string]string `json:"variables,omitempty"`
}

// RenderTemplateResponse mirrors proto/template/v1/template.proto.
type RenderTemplateResponse struct {
	TemplateID string `json:"template_id"`
	Subject    string `json:"subject"`
	Body       string `json:"body"`
}

// TemplateServiceServer is the gRPC server interface for TemplateService.
type TemplateServiceServer interface {
	RenderTemplate(context.Context, *RenderTemplateRequest) (*RenderTemplateResponse, error)
}

// TemplateServiceClient is the gRPC client interface for TemplateService.
type TemplateServiceClient interface {
	RenderTemplate(ctx context.Context, req *RenderTemplateRequest, opts ...grpc.CallOption) (*RenderTemplateResponse, error)
}

const renderTemplateMethod = "/template.v1.TemplateService/RenderTemplate"

var templateServiceDesc = grpc.ServiceDesc{
	ServiceName: "template.v1.TemplateService",
	HandlerType: (*TemplateServiceServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "RenderTemplate",
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				in := new(RenderTemplateRequest)
				if err := dec(in); err != nil {
					return nil, err
				}
				if interceptor == nil {
					return srv.(TemplateServiceServer).RenderTemplate(ctx, in)
				}
				info := &grpc.UnaryServerInfo{
					Server:     srv,
					FullMethod: renderTemplateMethod,
				}
				handler := func(ctx context.Context, req any) (any, error) {
					return srv.(TemplateServiceServer).RenderTemplate(ctx, req.(*RenderTemplateRequest))
				}
				return interceptor(ctx, in, info, handler)
			},
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "proto/template/v1/template.proto",
}

// RegisterTemplateServiceServer registers the TemplateService implementation on a gRPC server.
func RegisterTemplateServiceServer(s grpc.ServiceRegistrar, srv TemplateServiceServer) {
	s.RegisterService(&templateServiceDesc, srv)
}

// Server implements TemplateServiceServer backed by TemplateStore and Renderer.
type Server struct {
	store    repository.TemplateStore
	renderer template.Renderer
}

// NewServer creates a new TemplateService gRPC Server.
func NewServer(store repository.TemplateStore, renderer template.Renderer) *Server {
	return &Server{
		store:    store,
		renderer: renderer,
	}
}

// RenderTemplate fetches a template from Postgres and renders its subject and body.
func (s *Server) RenderTemplate(ctx context.Context, req *RenderTemplateRequest) (*RenderTemplateResponse, error) {
	if req == nil || req.TemplateID == "" {
		return nil, status.Error(codes.InvalidArgument, "template_id is required")
	}

	tpl, err := s.store.GetTemplateByID(ctx, req.TemplateID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "template %q not found", req.TemplateID)
		}
		return nil, status.Errorf(codes.Internal, "load template: %v", err)
	}

	if req.Channel != "" && model.Channel(req.Channel) != tpl.Channel {
		return nil, status.Errorf(codes.InvalidArgument, "template %q is for channel %q, not %q", tpl.ID, tpl.Channel, req.Channel)
	}

	subject, body, err := s.renderer.Render(tpl.SubjectTemplate, tpl.BodyTemplate, req.Variables)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	return &RenderTemplateResponse{
		TemplateID: tpl.ID,
		Subject:    subject,
		Body:       body,
	}, nil
}

// Client calls TemplateService over gRPC.
type Client struct {
	cc grpc.ClientConnInterface
}

// NewClient wraps a gRPC ClientConnInterface as a TemplateServiceClient.
func NewClient(cc grpc.ClientConnInterface) *Client {
	return &Client{cc: cc}
}

// RenderTemplate invokes the RenderTemplate RPC over gRPC.
func (c *Client) RenderTemplate(ctx context.Context, req *RenderTemplateRequest, opts ...grpc.CallOption) (*RenderTemplateResponse, error) {
	out := new(RenderTemplateResponse)
	callOpts := append([]grpc.CallOption{grpc.CallContentSubtype(jsonCodecName)}, opts...)
	if err := c.cc.Invoke(ctx, renderTemplateMethod, req, out, callOpts...); err != nil {
		return nil, fmt.Errorf("rpc RenderTemplate: %w", err)
	}
	return out, nil
}
