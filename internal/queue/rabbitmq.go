package queue

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/Nirvanjha2004/notification-engine/internal/model"
	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	ExchangeName    = "notifications.topic"
	DLXExchangeName = "notifications.dlx"
	DLQName         = "notifications.dlq"
	DLQRoutingKey   = "notify.dlq"

	EmailQueueName   = "email_queue"
	SMSQueueName     = "sms_queue"
	WebhookQueueName = "webhook_queue"
)

// Job represents a notification delivery job transmitted through RabbitMQ.
type Job struct {
	NotificationID string        `json:"notification_id"`
	Channel        model.Channel `json:"channel"`
	Recipient      string        `json:"recipient"`
	Subject        string        `json:"subject,omitempty"`
	Body           string        `json:"body"`
	Attempt        int           `json:"attempt"`
	MaxRetries     int           `json:"max_retries"`
}

// RoutingKeyForChannel returns the RabbitMQ topic routing key for a channel.
func RoutingKeyForChannel(ch model.Channel) string {
	return "notify." + string(ch)
}

// QueueNameForChannel returns the RabbitMQ queue name for a channel.
func QueueNameForChannel(ch model.Channel) string {
	switch ch {
	case model.ChannelEmail:
		return EmailQueueName
	case model.ChannelSMS:
		return SMSQueueName
	case model.ChannelWebhook:
		return WebhookQueueName
	default:
		return string(ch) + "_queue"
	}
}

// Publisher publishes notification jobs to the main exchange or DLQ.
type Publisher interface {
	Publish(ctx context.Context, job Job) error
	PublishDLQ(ctx context.Context, job Job) error
}

// RabbitMQ wraps an AMQP connection and channel with topology declarations.
type RabbitMQ struct {
	conn *amqp.Connection
	ch   *amqp.Channel
}

// Connect dials RabbitMQ and declares exchanges and channel queues.
func Connect(url string) (*RabbitMQ, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, fmt.Errorf("dial rabbitmq: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("open rabbitmq channel: %w", err)
	}

	rmq := &RabbitMQ{conn: conn, ch: ch}
	if err := rmq.declareTopology(); err != nil {
		_ = rmq.Close()
		return nil, err
	}
	return rmq, nil
}

func (r *RabbitMQ) declareTopology() error {
	if err := r.ch.ExchangeDeclare(ExchangeName, "topic", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare exchange %s: %w", ExchangeName, err)
	}
	if err := r.ch.ExchangeDeclare(DLXExchangeName, "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare dlx %s: %w", DLXExchangeName, err)
	}
	if _, err := r.ch.QueueDeclare(DLQName, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare dlq %s: %w", DLQName, err)
	}
	if err := r.ch.QueueBind(DLQName, DLQRoutingKey, DLXExchangeName, false, nil); err != nil {
		return fmt.Errorf("bind dlq: %w", err)
	}

	bindings := map[string]string{
		EmailQueueName:   RoutingKeyForChannel(model.ChannelEmail),
		SMSQueueName:     RoutingKeyForChannel(model.ChannelSMS),
		WebhookQueueName: RoutingKeyForChannel(model.ChannelWebhook),
	}
	args := amqp.Table{
		"x-dead-letter-exchange":    DLXExchangeName,
		"x-dead-letter-routing-key": DLQRoutingKey,
	}
	for qName, routingKey := range bindings {
		if _, err := r.ch.QueueDeclare(qName, true, false, false, false, args); err != nil {
			return fmt.Errorf("declare queue %s: %w", qName, err)
		}
		if err := r.ch.QueueBind(qName, routingKey, ExchangeName, false, nil); err != nil {
			return fmt.Errorf("bind queue %s -> %s: %w", qName, routingKey, err)
		}
	}
	return nil
}

// Publish publishes a job to the notifications.topic exchange with routing key notify.<channel>.
func (r *RabbitMQ) Publish(ctx context.Context, job Job) error {
	body, err := json.Marshal(job)
	if err != nil {
		return fmt.Errorf("marshal job: %w", err)
	}
	return r.ch.PublishWithContext(ctx, ExchangeName, RoutingKeyForChannel(job.Channel), false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Body:         body,
	})
}

// PublishDLQ routes a permanently failed job into the Dead-Letter Queue.
func (r *RabbitMQ) PublishDLQ(ctx context.Context, job Job) error {
	body, err := json.Marshal(job)
	if err != nil {
		return fmt.Errorf("marshal dlq job: %w", err)
	}
	return r.ch.PublishWithContext(ctx, DLXExchangeName, DLQRoutingKey, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Body:         body,
	})
}

// Consume starts consuming messages from the specified queue.
func (r *RabbitMQ) Consume(queueName string, prefetch int) (<-chan amqp.Delivery, error) {
	if prefetch > 0 {
		if err := r.ch.Qos(prefetch, 0, false); err != nil {
			return nil, fmt.Errorf("set qos: %w", err)
		}
	}
	return r.ch.Consume(queueName, "", false, false, false, false, nil)
}

// Close closes the AMQP channel and connection.
func (r *RabbitMQ) Close() error {
	if r.ch != nil {
		_ = r.ch.Close()
	}
	if r.conn != nil {
		return r.conn.Close()
	}
	return nil
}
