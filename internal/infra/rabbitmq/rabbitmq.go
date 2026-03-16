package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type PersistEvent struct {
	MsgID      string `json:"msg_id"`
	EventType  string `json:"event_type"`
	TraceID    string `json:"trace_id"`
	FromUserID int    `json:"from_user_id"`
	ToUserID   *int   `json:"to_user_id,omitempty"`
	GroupID    *int   `json:"group_id,omitempty"`
	Payload    string `json:"payload"`
	CreatedAt  int64  `json:"created_at"`
	Recipients []int  `json:"recipients,omitempty"`
}

type Client struct {
	conn     *amqp.Connection
	channel  *amqp.Channel
	exchange string
	queue    string
}

func New(url, exchange, queue string) (*Client, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, err
	}
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, err
	}
	if err := ch.ExchangeDeclare(exchange, "direct", true, false, false, false, nil); err != nil {
		ch.Close()
		conn.Close()
		return nil, err
	}
	if _, err := ch.QueueDeclare(queue, true, false, false, false, nil); err != nil {
		ch.Close()
		conn.Close()
		return nil, err
	}
	if err := ch.QueueBind(queue, queue, exchange, false, nil); err != nil {
		ch.Close()
		conn.Close()
		return nil, err
	}
	return &Client{conn: conn, channel: ch, exchange: exchange, queue: queue}, nil
}

func (c *Client) Close() error {
	if c == nil {
		return nil
	}
	var errs []error
	if c.channel != nil {
		errs = append(errs, c.channel.Close())
	}
	if c.conn != nil {
		errs = append(errs, c.conn.Close())
	}
	return errors.Join(errs...)
}

func (c *Client) PublishPersistEvent(ctx context.Context, event PersistEvent) error {
	body, err := json.Marshal(event)
	if err != nil {
		return err
	}
	publishCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return c.channel.PublishWithContext(publishCtx, c.exchange, c.queue, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Timestamp:    time.Now(),
		Body:         body,
	})
}

func (c *Client) Consume(ctx context.Context, handler func(PersistEvent) error) error {
	deliveries, err := c.channel.Consume(c.queue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case msg, ok := <-deliveries:
			if !ok {
				return nil
			}
			var event PersistEvent
			if err := json.Unmarshal(msg.Body, &event); err != nil {
				_ = msg.Nack(false, false)
				continue
			}
			if err := handler(event); err != nil {
				_ = msg.Nack(false, true)
				continue
			}
			_ = msg.Ack(false)
		}
	}
}

func (c *Client) ConsumeBatch(
	ctx context.Context,
	batchSize int,
	flushInterval time.Duration,
	handler func([]PersistEvent) error,
) error {
	if batchSize <= 0 {
		batchSize = 1
	}
	if flushInterval <= 0 {
		flushInterval = 200 * time.Millisecond
	}
	if err := c.channel.Qos(batchSize*2, 0, false); err != nil {
		return err
	}
	deliveries, err := c.channel.Consume(c.queue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}

	events := make([]PersistEvent, 0, batchSize)
	raw := make([]amqp.Delivery, 0, batchSize)
	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()

	flush := func() error {
		if len(events) == 0 {
			return nil
		}
		if err := handler(events); err != nil {
			for _, delivery := range raw {
				_ = delivery.Nack(false, true)
			}
			events = events[:0]
			raw = raw[:0]
			return err
		}
		for _, delivery := range raw {
			_ = delivery.Ack(false)
		}
		events = events[:0]
		raw = raw[:0]
		return nil
	}

	for {
		select {
		case <-ctx.Done():
			_ = flush()
			return nil
		case <-ticker.C:
			_ = flush()
		case msg, ok := <-deliveries:
			if !ok {
				_ = flush()
				return nil
			}
			var event PersistEvent
			if err := json.Unmarshal(msg.Body, &event); err != nil {
				_ = msg.Nack(false, false)
				continue
			}
			events = append(events, event)
			raw = append(raw, msg)
			if len(events) >= batchSize {
				_ = flush()
			}
		}
	}
}
