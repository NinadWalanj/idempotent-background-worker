package main

import (
	"encoding/json"
	"errors"
	"log"
	"math"
	"os"
	"time"

	"github.com/gomodule/redigo/redis"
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

func backoff(attempt int) time.Duration {
	base := 500 * time.Millisecond
	d := time.Duration(float64(base) * math.Pow(2, float64(attempt)))
	if d > 5*time.Second {
		return 5 * time.Second
	}
	return d
}

func process(j Job) error {
	log.Println("processing job_id", j.JobID, "attempt", j.Attempt, "force_fail", j.ForceFail)
	time.Sleep(300 * time.Millisecond)

	if j.ForceFail {
		return errors.New("forced failure for demo")
	}
	return nil
}

func publish(ch *amqp.Channel, queueName string, j Job) error {
	body, err := json.Marshal(j)
	if err != nil {
		return err
	}
	return ch.Publish(
		"",
		queueName,
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			Body:         body,
			DeliveryMode: amqp.Persistent,
		},
	)
}

func main() {
	rabbitURL := env("RABBIT_URL", "amqp://guest:guest@127.0.0.1:5672/")
	redisAddr := env("REDIS_ADDR", "127.0.0.1:6379")

	rc, err := redis.Dial("tcp", redisAddr)
	if err != nil {
		log.Fatal("redis connect failed:", err)
	}
	defer rc.Close()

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

	// allow multiple unacked deliveries per consumer
	if err := ch.Qos(10, 0, false); err != nil {
		log.Fatal("qos failed:", err)
	}

	_, err = ch.QueueDeclare("work_queue", true, false, false, false, nil)
	if err != nil {
		log.Fatal("queue declare failed:", err)
	}
	_, err = ch.QueueDeclare("dlq_queue", true, false, false, false, nil)
	if err != nil {
		log.Fatal("dlq declare failed:", err)
	}

	msgs, err := ch.Consume("work_queue", "", false, false, false, false, nil)
	if err != nil {
		log.Fatal("consume failed:", err)
	}

	log.Println("worker started with idempotency, inflight lock, retries, and DLQ")

	maxAttempts := 3

	for m := range msgs {
		var j Job
		if err := json.Unmarshal(m.Body, &j); err != nil {
			log.Println("bad json, send to dlq")
			_ = m.Ack(false)
			continue
		}

		processedKey := "processed:" + j.JobID
		inflightKey := "inflight:" + j.JobID

		// If already processed, ignore duplicates
		done, err := redis.Int(rc.Do("EXISTS", processedKey))
		if err != nil {
			log.Println("redis error:", err)
			_ = m.Nack(false, true)
			continue
		}
		if done == 1 {
			log.Println("duplicate ignored:", j.JobID)
			_ = m.Ack(false)
			continue
		}

		// Acquire inflight lock
		ok, err := redis.String(rc.Do("SET", inflightKey, "1", "NX", "EX", 30))
		if err == redis.ErrNil {
			log.Println("already inflight, requeue:", j.JobID)
			_ = m.Nack(false, true)
			continue
		}
		if err != nil || ok != "OK" {
			log.Println("redis lock error:", err)
			_ = m.Nack(false, true)
			continue
		}

		// Always release inflight at end of handling this delivery
		err = process(j)
		_, _ = rc.Do("DEL", inflightKey)

		if err == nil {
			_, err2 := rc.Do("SET", processedKey, "1", "EX", 3600)
			if err2 != nil {
				log.Println("failed to mark processed:", err2)
				_ = m.Nack(false, true)
				continue
			}
			log.Println("processed successfully:", j.JobID)
			_ = m.Ack(false)
			continue
		}

		// Failure path: retry or DLQ
		j.Attempt++
		if j.Attempt >= maxAttempts {
			log.Println("to DLQ:", j.JobID, "reason:", err.Error())
			_ = publish(ch, "dlq_queue", j)
			_ = m.Ack(false)
			continue
		}

		d := backoff(j.Attempt)
		log.Println("retrying:", j.JobID, "next_attempt:", j.Attempt, "in:", d.String())
		time.Sleep(d)

		// republish then ack original
		if err2 := publish(ch, "work_queue", j); err2 != nil {
			log.Println("republish failed:", err2)
			_ = m.Nack(false, true)
			continue
		}
		_ = m.Ack(false)
	}
}
