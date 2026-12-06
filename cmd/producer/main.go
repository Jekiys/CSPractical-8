package main

import (
	"encoding/json"
	"log"
	"time"

	"media-pipeline/model"

	"github.com/google/uuid"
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

	task := model.VideoTask{
		ID:         uuid.NewString(),
		Filename:   "video.mp4",
		Resolution: "1080p",
		CreatedAt:  time.Now(),
	}

	body, err := json.Marshal(task)
	if err != nil {
		log.Fatal(err)
	}

	err = ch.Publish(
		"",
		queue.Name,
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
		},
	)
	if err != nil {
		log.Fatal(err)
	}

	log.Printf("Task published: %s", body)
}
