package mq

import (
	"context"
	"encoding/json"

	rmq "github.com/apache/rocketmq-client-go/v2"
	"github.com/apache/rocketmq-client-go/v2/consumer"
	"github.com/apache/rocketmq-client-go/v2/primitive"
	"github.com/apache/rocketmq-client-go/v2/producer"
	"github.com/kurie222/GoDistributedChat/internal/config"
	"github.com/kurie222/GoDistributedChat/internal/model"
)

type Producer interface {
	Publish(ctx context.Context, payload []byte) error
	Close() error
}

type Consumer interface {
	Start(ctx context.Context) error
	Close() error
}

type NopProducer struct{}

func (NopProducer) Publish(context.Context, []byte) error { return nil }
func (NopProducer) Close() error                          { return nil }

type RocketProducer struct {
	p     rmq.Producer
	topic string
}

func NewProducer(cfg config.RocketMQConfig) (*RocketProducer, error) {
	p, err := rmq.NewProducer(
		producer.WithNameServer(cfg.NameServer),
		producer.WithGroupName(cfg.ProducerGroup),
	)
	if err != nil {
		return nil, err
	}
	if err := p.Start(); err != nil {
		return nil, err
	}
	return &RocketProducer{p: p, topic: cfg.Topic}, nil
}

func (p *RocketProducer) Publish(ctx context.Context, payload []byte) error {
	msg := primitive.NewMessage(p.topic, payload)
	_, err := p.p.SendSync(ctx, msg)
	return err
}

func (p *RocketProducer) Close() error { return p.p.Shutdown() }

type RocketConsumer struct {
	c rmq.PushConsumer
}

func NewConsumer(cfg config.RocketMQConfig, onMessage func(context.Context, model.ChatMessageEvent)) (*RocketConsumer, error) {
	c, err := rmq.NewPushConsumer(
		consumer.WithNameServer(cfg.NameServer),
		consumer.WithGroupName(cfg.ConsumerGroup),
	)
	if err != nil {
		return nil, err
	}
	err = c.Subscribe(cfg.Topic, consumer.MessageSelector{}, func(ctx context.Context, msgs ...*primitive.MessageExt) (consumer.ConsumeResult, error) {
		for _, msg := range msgs {
			var event model.ChatMessageEvent
			if err := json.Unmarshal(msg.Body, &event); err != nil {
				continue
			}
			onMessage(ctx, event)
		}
		return consumer.ConsumeSuccess, nil
	})
	if err != nil {
		return nil, err
	}
	return &RocketConsumer{c: c}, nil
}

func (c *RocketConsumer) Start(context.Context) error { return c.c.Start() }
func (c *RocketConsumer) Close() error                { return c.c.Shutdown() }
