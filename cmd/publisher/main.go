package main

import (
	"encoding/json"
	"log"
	"os"
	"time"

	"github.com/streadway/amqp"
)

type Job struct {
	JobID     string         `json:"job_id"`
	Attempt   int            `json:"attempt"`
	Kind      string         `json:"kind"`
	Payload   map[string]any `json:"payload"`
	ForceFail bool           `json:"force_fail"`
}

func env(key, fallback string) string {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	return v
}

func publish(ch *amqp.Channel, queueName string, j Job) error {
	body, err := json.Marshal(j)
	if err != nil {
		return err
	}
	return ch.Publish("", queueName, false, false, amqp.Publishing{
		ContentType:  "application/json",
		Body:         body,
		DeliveryMode: amqp.Persistent,
	})
}

func main() {
	rabbitURL := env("RABBIT_URL", "amqp://guest:guest@127.0.0.1:5672/")

	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		log.Fatal("rabbit connect failed:", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatal("channel failed:", err)
	}
	defer ch.Close()

	_, err = ch.QueueDeclare("work_queue", true, false, false, false, nil)
	if err != nil {
		log.Fatal("queue declare failed:", err)
	}
	_, err = ch.QueueDeclare("dlq_queue", true, false, false, false, nil)
	if err != nil {
		log.Fatal("dlq declare failed:", err)
	}

	okJob := Job{
		JobID:   "job_ok_10",
		Attempt: 0,
		Kind:    "send_email",
		Payload: map[string]any{"to": "ok@example.com"},
	}

	dupJob := Job{
		JobID:   "job_dup_10",
		Attempt: 0,
		Kind:    "send_email",
		Payload: map[string]any{"to": "dup@example.com"},
	}

	poison := Job{
		JobID:     "job_poison_10",
		Attempt:   0,
		Kind:      "send_email",
		Payload:   map[string]any{"to": "poison@example.com"},
		ForceFail: true,
	}

	log.Println("publishing ok job")
	_ = publish(ch, "work_queue", okJob)

	log.Println("publishing duplicate job twice")
	_ = publish(ch, "work_queue", dupJob)
	_ = publish(ch, "work_queue", dupJob)

	time.Sleep(200 * time.Millisecond)

	log.Println("publishing poison job")
	_ = publish(ch, "work_queue", poison)

	log.Println("done")
}
