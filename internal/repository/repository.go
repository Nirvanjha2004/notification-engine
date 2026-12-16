package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/Nirvanjha2004/notification-engine/internal/model"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	// ErrNotFound is returned when a requested record does not exist.
	ErrNotFound = errors.New("not found")
	// ErrDuplicateIdempotencyKey is returned when a notification with the same idempotency key already exists.
	ErrDuplicateIdempotencyKey = errors.New("duplicate idempotency key")
)

// TemplateStore defines persistence operations for notification templates.
type TemplateStore interface {
	UpsertTemplate(ctx context.Context, tpl *model.Template) (*model.Template, error)
	GetTemplateByID(ctx context.Context, id string) (*model.Template, error)
	ListTemplates(ctx context.Context) ([]model.Template, error)
}

// NotificationStore defines persistence operations for notifications and delivery attempts.
type NotificationStore interface {
	CreateNotification(ctx context.Context, n *model.Notification) (*model.Notification, error)
	GetNotificationByID(ctx context.Context, id string) (*model.Notification, error)
	GetNotificationByIdempotencyKey(ctx context.Context, key string) (*model.Notification, error)
	UpdateNotificationStatus(ctx context.Context, id string, status model.NotificationStatus, retryCount int) error
	RecordDeliveryAttempt(ctx context.Context, attempt *model.DeliveryAttempt) error
	Ping(ctx context.Context) error
}

// Store combines TemplateStore and NotificationStore.
type Store interface {
	TemplateStore
	NotificationStore
}

// PostgresStore implements Store using PostgreSQL via pgxpool.
type PostgresStore struct {
	pool *pgxpool.Pool
}

// NewPostgresStore creates a new PostgresStore.
func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{pool: pool}
}

// Ping verifies database connectivity.
func (s *PostgresStore) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

// UpsertTemplate inserts a new template or updates an existing one by ID.
func (s *PostgresStore) UpsertTemplate(ctx context.Context, tpl *model.Template) (*model.Template, error) {
	const query = `
		INSERT INTO templates (id, name, channel, subject_template, body_template)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (id) DO UPDATE SET
			name = EXCLUDED.name,
			channel = EXCLUDED.channel,
			subject_template = EXCLUDED.subject_template,
			body_template = EXCLUDED.body_template,
			updated_at = NOW()
		RETURNING id, name, channel, subject_template, body_template, created_at, updated_at
	`

	var out model.Template
	err := s.pool.QueryRow(ctx, query,
		tpl.ID,
		tpl.Name,
		tpl.Channel,
		tpl.SubjectTemplate,
		tpl.BodyTemplate,
	).Scan(
		&out.ID,
		&out.Name,
		&out.Channel,
		&out.SubjectTemplate,
		&out.BodyTemplate,
		&out.CreatedAt,
		&out.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("upsert template: %w", err)
	}
	return &out, nil
}

// GetTemplateByID fetches a single template by its ID.
func (s *PostgresStore) GetTemplateByID(ctx context.Context, id string) (*model.Template, error) {
	const query = `
		SELECT id, name, channel, subject_template, body_template, created_at, updated_at
		FROM templates
		WHERE id = $1
	`

	var out model.Template
	err := s.pool.QueryRow(ctx, query, id).Scan(
		&out.ID,
		&out.Name,
		&out.Channel,
		&out.SubjectTemplate,
		&out.BodyTemplate,
		&out.CreatedAt,
		&out.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get template by id: %w", err)
	}
	return &out, nil
}

// ListTemplates returns all templates ordered by creation time descending.
func (s *PostgresStore) ListTemplates(ctx context.Context) ([]model.Template, error) {
	const query = `
		SELECT id, name, channel, subject_template, body_template, created_at, updated_at
		FROM templates
		ORDER BY created_at DESC
	`

	rows, err := s.pool.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("list templates: %w", err)
	}
	defer rows.Close()

	templates := make([]model.Template, 0)
	for rows.Next() {
		var t model.Template
		if err := rows.Scan(
			&t.ID,
			&t.Name,
			&t.Channel,
			&t.SubjectTemplate,
			&t.BodyTemplate,
			&t.CreatedAt,
			&t.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan template: %w", err)
		}
		templates = append(templates, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate templates: %w", err)
	}
	return templates, nil
}

// CreateNotification inserts a new notification record with status QUEUED.
func (s *PostgresStore) CreateNotification(ctx context.Context, n *model.Notification) (*model.Notification, error) {
	const query = `
		INSERT INTO notifications (id, idempotency_key, channel, recipient, template_id, rendered_payload, status, retry_count)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id, idempotency_key, channel, recipient, template_id, rendered_payload, status, retry_count, created_at, updated_at
	`

	var out model.Notification
	err := s.pool.QueryRow(ctx, query,
		n.ID,
		n.IdempotencyKey,
		n.Channel,
		n.Recipient,
		n.TemplateID,
		n.RenderedPayload,
		n.Status,
		n.RetryCount,
	).Scan(
		&out.ID,
		&out.IdempotencyKey,
		&out.Channel,
		&out.Recipient,
		&out.TemplateID,
		&out.RenderedPayload,
		&out.Status,
		&out.RetryCount,
		&out.CreatedAt,
		&out.UpdatedAt,
	)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return nil, ErrDuplicateIdempotencyKey
		}
		return nil, fmt.Errorf("create notification: %w", err)
	}
	out.Attempts = make([]model.DeliveryAttempt, 0)
	return &out, nil
}

// GetNotificationByID retrieves a notification along with its delivery attempt history.
func (s *PostgresStore) GetNotificationByID(ctx context.Context, id string) (*model.Notification, error) {
	const notifQuery = `
		SELECT id, idempotency_key, channel, recipient, template_id, rendered_payload, status, retry_count, created_at, updated_at
		FROM notifications
		WHERE id = $1
	`

	var out model.Notification
	err := s.pool.QueryRow(ctx, notifQuery, id).Scan(
		&out.ID,
		&out.IdempotencyKey,
		&out.Channel,
		&out.Recipient,
		&out.TemplateID,
		&out.RenderedPayload,
		&out.Status,
		&out.RetryCount,
		&out.CreatedAt,
		&out.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get notification by id: %w", err)
	}

	const attemptsQuery = `
		SELECT id, notification_id, attempt_number, provider_status_code, error_message, latency_ms, attempted_at
		FROM delivery_attempts
		WHERE notification_id = $1
		ORDER BY attempt_number ASC
	`

	rows, err := s.pool.Query(ctx, attemptsQuery, id)
	if err != nil {
		return nil, fmt.Errorf("query delivery attempts: %w", err)
	}
	defer rows.Close()

	out.Attempts = make([]model.DeliveryAttempt, 0)
	for rows.Next() {
		var a model.DeliveryAttempt
		if err := rows.Scan(
			&a.ID,
			&a.NotificationID,
			&a.AttemptNumber,
			&a.ProviderStatusCode,
			&a.ErrorMessage,
			&a.LatencyMs,
			&a.AttemptedAt,
		); err != nil {
			return nil, fmt.Errorf("scan delivery attempt: %w", err)
		}
		out.Attempts = append(out.Attempts, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate delivery attempts: %w", err)
	}

	return &out, nil
}

// GetNotificationByIdempotencyKey retrieves an existing notification by its idempotency key.
func (s *PostgresStore) GetNotificationByIdempotencyKey(ctx context.Context, key string) (*model.Notification, error) {
	const query = `
		SELECT id, idempotency_key, channel, recipient, template_id, rendered_payload, status, retry_count, created_at, updated_at
		FROM notifications
		WHERE idempotency_key = $1
	`

	var out model.Notification
	err := s.pool.QueryRow(ctx, query, key).Scan(
		&out.ID,
		&out.IdempotencyKey,
		&out.Channel,
		&out.Recipient,
		&out.TemplateID,
		&out.RenderedPayload,
		&out.Status,
		&out.RetryCount,
		&out.CreatedAt,
		&out.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get notification by idempotency key: %w", err)
	}
	out.Attempts = make([]model.DeliveryAttempt, 0)
	return &out, nil
}

// UpdateNotificationStatus updates the status and retry_count of a notification.
func (s *PostgresStore) UpdateNotificationStatus(ctx context.Context, id string, status model.NotificationStatus, retryCount int) error {
	const query = `
		UPDATE notifications
		SET status = $2, retry_count = $3, updated_at = NOW()
		WHERE id = $1
	`
	tag, err := s.pool.Exec(ctx, query, id, status, retryCount)
	if err != nil {
		return fmt.Errorf("update notification status: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// RecordDeliveryAttempt inserts a delivery attempt audit row.
func (s *PostgresStore) RecordDeliveryAttempt(ctx context.Context, attempt *model.DeliveryAttempt) error {
	const query = `
		INSERT INTO delivery_attempts (notification_id, attempt_number, provider_status_code, error_message, latency_ms)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING id, attempted_at
	`
	err := s.pool.QueryRow(ctx, query,
		attempt.NotificationID,
		attempt.AttemptNumber,
		attempt.ProviderStatusCode,
		attempt.ErrorMessage,
		attempt.LatencyMs,
	).Scan(&attempt.ID, &attempt.AttemptedAt)
	if err != nil {
		return fmt.Errorf("record delivery attempt: %w", err)
	}
	return nil
}
