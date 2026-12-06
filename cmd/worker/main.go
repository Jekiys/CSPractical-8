package main

import (
	"encoding/json"
	"log"
	"time"

	"media-pipeline/model"

	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatal(err)
	}
	defer ch.Close()

	queue, err := ch.QueueDeclare(
		"video_tasks",
		true,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		log.Fatal(err)
	}

	msgs, err := ch.Consume(
		queue.Name,
		"",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		log.Fatal(err)
	}

	log.Println("Worker started. Waiting for tasks...")

	for msg := range msgs {
		var task model.VideoTask

		err := json.Unmarshal(msg.Body, &task)
		if err != nil {
			log.Println("Invalid message:", err)
			msg.Nack(false, false)
			continue
		}

		log.Printf("Processing task: %s, file: %s, resolution: %s",
			task.ID, task.Filename, task.Resolution)

		time.Sleep(2 * time.Second)

		log.Printf("Task completed: %s", task.ID)

		if err := msg.Ack(false); err != nil {
			log.Println("ACK error:", err)
		}
	}
}
