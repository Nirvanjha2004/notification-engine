package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/Nirvanjha2004/notification-engine/internal/metrics"
	"github.com/Nirvanjha2004/notification-engine/internal/middleware"
	"github.com/Nirvanjha2004/notification-engine/internal/model"
	"github.com/Nirvanjha2004/notification-engine/internal/queue"
	"github.com/Nirvanjha2004/notification-engine/internal/repository"
	"github.com/Nirvanjha2004/notification-engine/internal/template"
	"github.com/Nirvanjha2004/notification-engine/internal/templatesvc"
	"github.com/go-chi/chi/v5"
	"github.com/oklog/ulid/v2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Handler holds dependencies for the Ingestion API HTTP handlers.
type Handler struct {
	store          repository.Store
	renderer       template.Renderer
	templateClient templatesvc.TemplateServiceClient
	publisher      queue.Publisher
	metrics        *metrics.Registry
	logger         *slog.Logger
}

// HandlerOption configures optional Phase 3+ dependencies on Handler.
type HandlerOption func(*Handler)

// WithTemplateClient enables rendering templates via the gRPC Template Microservice.
func WithTemplateClient(client templatesvc.TemplateServiceClient) HandlerOption {
	return func(h *Handler) { h.templateClient = client }
}

// WithPublisher enables publishing queued notifications to RabbitMQ.
func WithPublisher(pub queue.Publisher) HandlerOption {
	return func(h *Handler) { h.publisher = pub }
}

// WithMetrics attaches a Prometheus metrics registry to the handler.
func WithMetrics(reg *metrics.Registry) HandlerOption {
	return func(h *Handler) { h.metrics = reg }
}

// NewHandler creates a new HTTP Handler.
func NewHandler(store repository.Store, renderer template.Renderer, logger *slog.Logger, opts ...HandlerOption) *Handler {
	if logger == nil {
		logger = slog.Default()
	}
	h := &Handler{
		store:    store,
		renderer: renderer,
		logger:   logger,
	}
	for _, opt := range opts {
		opt(h)
	}
	return h
}

type upsertTemplateRequest struct {
	ID              string        `json:"id"`
	Name            string        `json:"name"`
	Channel         model.Channel `json:"channel"`
	SubjectTemplate string        `json:"subject_template"`
	BodyTemplate    string        `json:"body_template"`
}

type createNotificationRequest struct {
	Channel    model.Channel     `json:"channel"`
	Recipient  string            `json:"recipient"`
	TemplateID string            `json:"template_id"`
	Variables  map[string]string `json:"variables"`
	Subject    string            `json:"subject"`
	Body       string            `json:"body"`
}

type createNotificationResponse struct {
	NotificationID string                   `json:"notification_id"`
	Status         model.NotificationStatus `json:"status"`
	Deduplicated   bool                     `json:"deduplicated"`
}

type errorResponse struct {
	Error string `json:"error"`
}

// Healthz handles liveness checks.
func (h *Handler) Healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// Readyz handles readiness checks by pinging PostgreSQL.
func (h *Handler) Readyz(w http.ResponseWriter, r *http.Request) {
	if err := h.store.Ping(r.Context()); err != nil {
		h.logger.Error("readiness check failed", "error", err)
		writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "database unavailable"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

// UpsertTemplate handles POST /api/v1/templates.
func (h *Handler) UpsertTemplate(w http.ResponseWriter, r *http.Request) {
	var req upsertTemplateRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return
	}

	req.ID = strings.TrimSpace(req.ID)
	req.Name = strings.TrimSpace(req.Name)
	req.BodyTemplate = strings.TrimSpace(req.BodyTemplate)

	if req.Name == "" {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "name is required"})
		return
	}
	if !req.Channel.IsValid() {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "channel must be one of: email, sms, webhook"})
		return
	}
	if req.BodyTemplate == "" {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "body_template is required"})
		return
	}
	if req.ID == "" {
		req.ID = "tpl_" + ulid.Make().String()
	}

	saved, err := h.store.UpsertTemplate(r.Context(), &model.Template{
		ID:              req.ID,
		Name:            req.Name,
		Channel:         req.Channel,
		SubjectTemplate: req.SubjectTemplate,
		BodyTemplate:    req.BodyTemplate,
	})
	if err != nil {
		h.logger.Error("failed to upsert template", "error", err, "template_id", req.ID)
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "failed to save template"})
		return
	}

	writeJSON(w, http.StatusCreated, saved)
}

// GetTemplate handles GET /api/v1/templates/{template_id}.
func (h *Handler) GetTemplate(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "template_id")
	tpl, err := h.store.GetTemplateByID(r.Context(), id)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, errorResponse{Error: "template not found"})
			return
		}
		h.logger.Error("failed to get template", "error", err, "template_id", id)
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "failed to fetch template"})
		return
	}
	writeJSON(w, http.StatusOK, tpl)
}

// ListTemplates handles GET /api/v1/templates.
func (h *Handler) ListTemplates(w http.ResponseWriter, r *http.Request) {
	templates, err := h.store.ListTemplates(r.Context())
	if err != nil {
		h.logger.Error("failed to list templates", "error", err)
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "failed to list templates"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"templates": templates})
}

// CreateNotification handles POST /api/v1/notifications.
func (h *Handler) CreateNotification(w http.ResponseWriter, r *http.Request) {
	var req createNotificationRequest
	if err := decodeJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return
	}

	req.Recipient = strings.TrimSpace(req.Recipient)
	req.TemplateID = strings.TrimSpace(req.TemplateID)
	req.Body = strings.TrimSpace(req.Body)

	if !req.Channel.IsValid() {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "channel must be one of: email, sms, webhook"})
		return
	}
	if req.Recipient == "" {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "recipient is required"})
		return
	}
	if req.TemplateID == "" && req.Body == "" {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "either template_id or body is required"})
		return
	}

	var idempotencyKey *string
	if rawKey := strings.TrimSpace(r.Header.Get("Idempotency-Key")); rawKey != "" {
		idempotencyKey = &rawKey
		// Fast-path check before rendering/inserting (Redis gate will front this in Phase 2).
		existing, err := h.store.GetNotificationByIdempotencyKey(r.Context(), rawKey)
		if err == nil {
			writeJSON(w, http.StatusAccepted, createNotificationResponse{
				NotificationID: existing.ID,
				Status:         existing.Status,
				Deduplicated:   true,
			})
			return
		}
		if !errors.Is(err, repository.ErrNotFound) {
			h.logger.Error("failed idempotency lookup", "error", err)
			writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "failed to process notification"})
			return
		}
	}

	var (
		renderedSubject string
		renderedBody    string
		templateIDPtr   *string
	)

	if req.TemplateID != "" {
		if h.templateClient != nil {
			resp, err := h.templateClient.RenderTemplate(r.Context(), &templatesvc.RenderTemplateRequest{
				TemplateID: req.TemplateID,
				Channel:    string(req.Channel),
				Variables:  req.Variables,
			})
			if err != nil {
				switch status.Code(err) {
				case codes.NotFound:
					writeJSON(w, http.StatusNotFound, errorResponse{Error: status.Convert(err).Message()})
				case codes.InvalidArgument:
					writeJSON(w, http.StatusBadRequest, errorResponse{Error: status.Convert(err).Message()})
				default:
					h.logger.Error("template-svc gRPC call failed", "error", err, "template_id", req.TemplateID)
					writeJSON(w, http.StatusBadGateway, errorResponse{Error: "template service unavailable"})
				}
				return
			}
			renderedSubject = resp.Subject
			renderedBody = resp.Body
			idCopy := resp.TemplateID
			templateIDPtr = &idCopy
		} else {
			tpl, err := h.store.GetTemplateByID(r.Context(), req.TemplateID)
			if err != nil {
				if errors.Is(err, repository.ErrNotFound) {
					writeJSON(w, http.StatusNotFound, errorResponse{Error: fmt.Sprintf("template %q not found", req.TemplateID)})
					return
				}
				h.logger.Error("failed to load template", "error", err, "template_id", req.TemplateID)
				writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "failed to load template"})
				return
			}
			if tpl.Channel != req.Channel {
				writeJSON(w, http.StatusBadRequest, errorResponse{
					Error: fmt.Sprintf("template %q is for channel %q, not %q", tpl.ID, tpl.Channel, req.Channel),
				})
				return
			}

			renderedSubject, renderedBody, err = h.renderer.Render(tpl.SubjectTemplate, tpl.BodyTemplate, req.Variables)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
				return
			}
			templateIDPtr = &tpl.ID
		}
	} else {
		var err error
		renderedSubject, renderedBody, err = h.renderer.Render(req.Subject, req.Body, req.Variables)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
			return
		}
	}

	payloadBytes, err := json.Marshal(model.RenderedPayload{
		TemplateID: req.TemplateID,
		Subject:    renderedSubject,
		Body:       renderedBody,
		Variables:  req.Variables,
	})
	if err != nil {
		h.logger.Error("failed to marshal rendered payload", "error", err)
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "failed to encode payload"})
		return
	}

	notifID, ok := middleware.NotificationIDFromContext(r.Context())
	if !ok {
		notifID = "ntf_" + ulid.Make().String()
	}

	notif := &model.Notification{
		ID:              notifID,
		IdempotencyKey:  idempotencyKey,
		Channel:         req.Channel,
		Recipient:       req.Recipient,
		TemplateID:      templateIDPtr,
		RenderedPayload: payloadBytes,
		Status:          model.StatusQueued,
		RetryCount:      0,
	}

	created, err := h.store.CreateNotification(r.Context(), notif)
	if err != nil {
		if errors.Is(err, repository.ErrDuplicateIdempotencyKey) && idempotencyKey != nil {
			existing, lookupErr := h.store.GetNotificationByIdempotencyKey(r.Context(), *idempotencyKey)
			if lookupErr == nil {
				writeJSON(w, http.StatusAccepted, createNotificationResponse{
					NotificationID: existing.ID,
					Status:         existing.Status,
					Deduplicated:   true,
				})
				return
			}
		}
		h.logger.Error("failed to create notification", "error", err)
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "failed to queue notification"})
		return
	}

	if h.publisher != nil {
		job := queue.Job{
			NotificationID: created.ID,
			Channel:        created.Channel,
			Recipient:      created.Recipient,
			Subject:        renderedSubject,
			Body:           renderedBody,
			Attempt:        1,
			MaxRetries:     5,
		}
		if pubErr := h.publisher.Publish(r.Context(), job); pubErr != nil {
			h.logger.Error("failed to publish notification to RabbitMQ", "error", pubErr, "notification_id", created.ID)
			writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "failed to enqueue notification"})
			return
		}
	}

	h.metrics.IncIngested(string(created.Channel), false)

	h.logger.Info("notification queued",
		"notification_id", created.ID,
		"channel", created.Channel,
		"api_key_present", r.Header.Get("X-API-Key") != "",
	)

	writeJSON(w, http.StatusAccepted, createNotificationResponse{
		NotificationID: created.ID,
		Status:         created.Status,
		Deduplicated:   false,
	})
}

// GetNotification handles GET /api/v1/notifications/{notification_id}.
func (h *Handler) GetNotification(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "notification_id")
	notif, err := h.store.GetNotificationByID(r.Context(), id)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, errorResponse{Error: "notification not found"})
			return
		}
		h.logger.Error("failed to fetch notification", "error", err, "notification_id", id)
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "failed to fetch notification"})
		return
	}
	writeJSON(w, http.StatusOK, notif)
}

// ReplayNotification handles POST /api/v1/notifications/{notification_id}/replay.
// It resets a FAILED_DLQ notification back to QUEUED and republishes it to RabbitMQ.
func (h *Handler) ReplayNotification(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "notification_id")
	notif, err := h.store.GetNotificationByID(r.Context(), id)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, errorResponse{Error: "notification not found"})
			return
		}
		h.logger.Error("failed to fetch notification for replay", "error", err, "notification_id", id)
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "failed to fetch notification"})
		return
	}

	if notif.Status != model.StatusFailedDLQ {
		writeJSON(w, http.StatusConflict, errorResponse{
			Error: fmt.Sprintf("notification %q has status %q; only FAILED_DLQ notifications can be replayed", notif.ID, notif.Status),
		})
		return
	}

	var rendered model.RenderedPayload
	if err := json.Unmarshal(notif.RenderedPayload, &rendered); err != nil {
		h.logger.Error("failed to decode rendered_payload for replay", "error", err, "notification_id", id)
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "corrupted notification payload"})
		return
	}

	if err := h.store.UpdateNotificationStatus(r.Context(), notif.ID, model.StatusQueued, 0); err != nil {
		h.logger.Error("failed to reset notification status for replay", "error", err, "notification_id", id)
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "failed to update notification status"})
		return
	}

	if h.publisher != nil {
		job := queue.Job{
			NotificationID: notif.ID,
			Channel:        notif.Channel,
			Recipient:      notif.Recipient,
			Subject:        rendered.Subject,
			Body:           rendered.Body,
			Attempt:        1,
			MaxRetries:     5,
		}
		if pubErr := h.publisher.Publish(r.Context(), job); pubErr != nil {
			h.logger.Error("failed to republish replayed notification", "error", pubErr, "notification_id", id)
			writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "failed to republish notification"})
			return
		}
	}

	h.logger.Info("dlq notification replayed", "notification_id", notif.ID, "channel", notif.Channel)
	writeJSON(w, http.StatusAccepted, createNotificationResponse{
		NotificationID: notif.ID,
		Status:         model.StatusQueued,
		Deduplicated:   false,
	})
}

func decodeJSON(r *http.Request, dst any) error {
	defer r.Body.Close()
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20)) // 1 MiB limit
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("invalid JSON body: %w", err)
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
