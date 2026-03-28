package main

import (
	"context"
	"encoding/json"
	"log"
	"net/url"

	"github.com/segmentio/kafka-go"
)

// KafkaProducer wraps a kafka writer for publishing page metadata
type KafkaProducer struct {
	writer *kafka.Writer
}

func newKafkaProducer(brokers []string, topic string) *KafkaProducer {
	w := &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Topic:                  topic,
		Balancer:               &kafka.Hash{}, // partition by key (domain)
		AllowAutoTopicCreation: true,
	}
	return &KafkaProducer{writer: w}
}

// Publish sends page metadata to kafka, keyed by domain
func (p *KafkaProducer) Publish(meta *PageMetadata) error {
	data, err := json.Marshal(meta)
	if err != nil {
		return err
	}

	msg := kafka.Message{
		Key:   []byte(meta.Domain),
		Value: data,
	}

	err = p.writer.WriteMessages(context.Background(), msg)
	if err != nil {
		return err
	}
	log.Printf("published metadata for %s to kafka", meta.URL)
	return nil
}

func (p *KafkaProducer) Close() {
	if err := p.writer.Close(); err != nil {
		log.Printf("error closing kafka producer: %v", err)
	}
}

// consumeFromKafka reads URLs from the crawl-jobs topic and feeds them
// into the worker pool channel. This blocks forever.
func consumeFromKafka(brokers []string, topic string, urlChan chan<- string) {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		Topic:    topic,
		GroupID:  "producer-crawlers",
		MinBytes: 1,
		MaxBytes: 10e6, // 10MB
	})
	defer reader.Close()

	log.Printf("kafka consumer started on topic %s", topic)

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Printf("error reading from kafka: %v", err)
			continue
		}

		// gateway sends {"job_id":"...", "url":"..."}, extract the url
		var crawlJob struct {
			URL string `json:"url"`
		}
		rawURL := string(msg.Value)
		if err := json.Unmarshal(msg.Value, &crawlJob); err == nil && crawlJob.URL != "" {
			rawURL = crawlJob.URL
		}

		// basic validation
		parsed, err := url.Parse(rawURL)
		if err != nil || parsed.Scheme == "" {
			log.Printf("skipping invalid URL from kafka: %s", string(msg.Value))
			continue
		}

		log.Printf("received crawl job: %s", rawURL)
		urlChan <- rawURL
	}
}
