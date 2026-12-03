// Package queue централізує підключення до RabbitMQ та декларацію топології.
package queue

import (
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	URL      = "amqp://guest:guest@localhost:5672/"
	Main     = "video_tasks"
	DLX      = "tasks_dlx"
	DLQ      = "video_tasks_dlq"
	DLQRoute = "dead_letter"
)

// Connect встановлює з'єднання з брокером, повторюючи спроби, поки RabbitMQ стартує.
func Connect(url string) (*amqp.Connection, error) {
	var lastErr error
	for attempt := 1; attempt <= 10; attempt++ {
		conn, err := amqp.Dial(url)
		if err == nil {
			return conn, nil
		}
		lastErr = err
		time.Sleep(2 * time.Second)
	}
	return nil, fmt.Errorf("rabbitmq unavailable after 10 attempts: %w", lastErr)
}

// Declare створює DLX, DLQ, основну чергу та всі потрібні зв'язки.
func Declare(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare(DLX, "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare exchange %s: %w", DLX, err)
	}
	if _, err := ch.QueueDeclare(DLQ, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare queue %s: %w", DLQ, err)
	}
	if err := ch.QueueBind(DLQ, DLQRoute, DLX, false, nil); err != nil {
		return fmt.Errorf("bind %s: %w", DLQ, err)
	}
	_, err := ch.QueueDeclare(Main, true, false, false, false, amqp.Table{
		"x-dead-letter-exchange":    DLX,
		"x-dead-letter-routing-key": DLQRoute,
	})
	if err != nil {
		return fmt.Errorf("declare queue %s: %w", Main, err)
	}
	return nil
}
