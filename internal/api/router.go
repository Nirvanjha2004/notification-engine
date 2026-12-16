package api

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/Nirvanjha2004/notification-engine/internal/metrics"
	appmw "github.com/Nirvanjha2004/notification-engine/internal/middleware"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
)

// RouterOptions holds optional middleware attached to API routes.
type RouterOptions struct {
	RateLimiter      *appmw.RateLimiter
	IdempotencyGuard *appmw.IdempotencyGuard
	Metrics          *metrics.Registry
}

// NewRouter wires all HTTP routes and middleware for the Ingestion API.
func NewRouter(h *Handler, logger *slog.Logger, opts ...RouterOptions) http.Handler {
	var opt RouterOptions
	if len(opts) > 0 {
		opt = opts[0]
	}

	r := chi.NewRouter()

	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(requestLogger(logger))
	r.Use(middleware.Recoverer)
	r.Use(middleware.Timeout(30 * time.Second))

	r.Get("/healthz", h.Healthz)
	r.Get("/readyz", h.Readyz)
	if opt.Metrics != nil {
		r.Handle("/metrics", opt.Metrics.Handler())
	}

	r.Route("/api/v1", func(r chi.Router) {
		if opt.RateLimiter != nil {
			r.Use(opt.RateLimiter.Middleware())
		}

		r.Post("/templates", h.UpsertTemplate)
		r.Get("/templates", h.ListTemplates)
		r.Get("/templates/{template_id}", h.GetTemplate)

		r.With(optionalMiddleware(opt.IdempotencyGuard)).Post("/notifications", h.CreateNotification)
		r.Get("/notifications/{notification_id}", h.GetNotification)
		r.Post("/notifications/{notification_id}/replay", h.ReplayNotification)
	})

	return r
}

func optionalMiddleware(g *appmw.IdempotencyGuard) func(http.Handler) http.Handler {
	if g == nil {
		return func(next http.Handler) http.Handler { return next }
	}
	return g.Middleware()
}

func requestLogger(logger *slog.Logger) func(http.Handler) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			next.ServeHTTP(ww, r)
			logger.Info("http request",
				"method", r.Method,
				"path", r.URL.Path,
				"status", ww.Status(),
				"duration_ms", time.Since(start).Milliseconds(),
				"request_id", middleware.GetReqID(r.Context()),
			)
		})
	}
}
