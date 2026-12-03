// Worker конкурентно обробляє завдання з черги, підтверджує їх через ACK
// та відправляє некоректні повідомлення в Dead Letter Queue.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"media-pipeline/internal/queue"
	"media-pipeline/model"
)

func main() {
	workers := flag.Int("workers", 3, "кількість горутин у пулі")
	prefetch := flag.Int("prefetch", 3, "QoS prefetch count")
	flag.Parse()

	conn, err := queue.Connect(queue.URL)
	if err != nil {
		log.Fatalf("[WORKER] Connection failed: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("[WORKER] Channel failed: %v", err)
	}
	defer ch.Close()

	if err := queue.Declare(ch); err != nil {
		log.Fatalf("[WORKER] Topology declaration failed: %v", err)
	}
	if err := ch.Qos(*prefetch, 0, false); err != nil {
		log.Fatalf("[WORKER] QoS failed: %v", err)
	}

	deliveries, err := ch.Consume(queue.Main, "worker-pool", false, false, false, false, nil)
	if err != nil {
		log.Fatalf("[WORKER] Consume failed: %v", err)
	}

	log.Printf("[WORKER] Connected. Queue %q and DLQ %q are ready", queue.Main, queue.DLQ)
	log.Printf("[WORKER] Starting Worker Pool with %d concurrent goroutines (QoS Prefetch=%d)...", *workers, *prefetch)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var wg sync.WaitGroup
	for id := 1; id <= *workers; id++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for msg := range deliveries {
				handle(ch, id, msg)
			}
		}(id)
	}

	<-ctx.Done()
	log.Printf("[WORKER] Shutdown signal received, waiting for active goroutines...")
	if err := ch.Cancel("worker-pool", false); err != nil {
		log.Printf("[WORKER] Cancel consumer: %v", err)
	}
	wg.Wait()
	log.Printf("[WORKER] All workers stopped gracefully")
}

func handle(ch *amqp.Channel, id int, msg amqp.Delivery) {
	start := time.Now()
	var task model.VideoTask
	if err := json.Unmarshal(msg.Body, &task); err != nil {
		log.Printf("[WORKER-%d] [ERROR] Unmarshaling failed: %v -> Sending NACK (requeue=false) to DLX", id, err)
		_ = msg.Nack(false, false)
		return
	}
	if !model.IsSupportedResolution(task.Resolution) {
		log.Printf("[WORKER-%d] [ERROR] Unsupported resolution %q for ID=%s -> Sending NACK (requeue=false) to DLX", id, task.Resolution, task.ID)
		_ = msg.Nack(false, false)
		return
	}

	log.Printf("[WORKER-%d] Received task ID=%s Filename=%q Res=%q", id, task.ID, task.Filename, task.Resolution)
	time.Sleep(1 * time.Second) // імітація ресурсомісткого транскодування
	log.Printf("[WORKER-%d] [DONE] Task ID=%s processed in %s -> Sending ACK", id, task.ID, time.Since(start).Round(time.Millisecond))
	if err := msg.Ack(false); err != nil {
		log.Printf("[WORKER-%d] [ERROR] ACK failed: %v", id, err)
	}
}
