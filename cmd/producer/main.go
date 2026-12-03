// Producer публікує завдання на обробку відео в чергу RabbitMQ.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"

	"media-pipeline/internal/queue"
	"media-pipeline/model"
)

var demoFiles = []string{
	"cement_bags.mp4",
	"bricks_red.mp4",
	"drywall_sheets.mp4",
	"ceramic_tiles.mp4",
	"paint_white.mp4",
	"timber_beams.mp4",
}

var demoResolutions = []string{"1080p", "720p", "480p"}

func main() {
	count := flag.Int("count", 6, "кількість коректних завдань")
	raw := flag.String("raw", "", "довільний JSON для демонстрації DLQ")
	rawFile := flag.String("raw-file", "", "файл із довільним JSON для демонстрації DLQ")
	flag.Parse()

	conn, err := queue.Connect(queue.URL)
	if err != nil {
		log.Fatalf("[PRODUCER] Connection failed: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("[PRODUCER] Channel failed: %v", err)
	}
	defer ch.Close()

	if err := queue.Declare(ch); err != nil {
		log.Fatalf("[PRODUCER] Topology declaration failed: %v", err)
	}
	log.Printf("[PRODUCER] Connected to RabbitMQ, queue %q is ready", queue.Main)

	payload := []byte(*raw)
	if *rawFile != "" {
		payload, err = os.ReadFile(*rawFile)
		if err != nil {
			log.Fatalf("[PRODUCER] Read payload file: %v", err)
		}
	}
	if len(payload) > 0 {
		publish(ch, payload)
		log.Printf("[PRODUCER] Published raw payload (%d bytes) for DLQ demo", len(payload))
		return
	}

	for i := 0; i < *count; i++ {
		task := model.VideoTask{
			ID:         uuid.NewString(),
			Filename:   demoFiles[i%len(demoFiles)],
			Resolution: demoResolutions[i%len(demoResolutions)],
			CreatedAt:  time.Now().UTC(),
		}
		body, err := json.Marshal(task)
		if err != nil {
			log.Fatalf("[PRODUCER] Marshal failed: %v", err)
		}
		publish(ch, body)
		log.Printf("[PRODUCER] Published task ID=%s Filename=%q Res=%q", task.ID[:8], task.Filename, task.Resolution)
	}
}

func publish(ch *amqp.Channel, body []byte) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := ch.PublishWithContext(ctx, "", queue.Main, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Body:         body,
	})
	if err != nil {
		log.Fatalf("[PRODUCER] Publish failed: %v", err)
	}
}
