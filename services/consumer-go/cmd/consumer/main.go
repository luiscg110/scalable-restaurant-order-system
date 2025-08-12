package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/segmentio/kafka-go"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	app "github.com/luiscg110/scalable-restaurant-order-system/services/consumer-go/app"
	domain "github.com/luiscg110/scalable-restaurant-order-system/services/consumer-go/domain"
	infra "github.com/luiscg110/scalable-restaurant-order-system/services/consumer-go/infra"
)

func main() {
	// --- Config ---
	brokers := envOr("KAFKA_BROKERS", "redpanda:9092")
	topic := envOr("ORDERS_TOPIC", "orders.v1")
	group := envOr("CONSUMER_GROUP", "order-consumers")
	mongoURL := envOr("MONGO_URL", "mongodb://mongodb:27017")
	mongoDBName := envOr("MONGO_DB", "orders")

	// --- Context with graceful shutdown ---
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		c := make(chan os.Signal, 1)
		signal.Notify(c, os.Interrupt, syscall.SIGTERM)
		<-c
		cancel()
	}()

	// --- Mongo ---
	mc, err := mongo.Connect(ctx, options.Client().ApplyURI(mongoURL))
	must(err)
	defer func() { _ = mc.Disconnect(context.Background()) }()
	db := mc.Database(mongoDBName)

	// --- Repo + Handler (Domain Entity applied) ---
	repo := infra.NewMongoRepo(ctx, db)
	handler := app.NewOrderHandler(repo)

	// --- Kafka Reader ---
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{brokers},
		Topic:    topic,
		GroupID:  group,
		MinBytes: 1,
		MaxBytes: 10e6,
	})
	defer func() { _ = r.Close() }()

	log.Printf("consumer started | topic=%s group=%s", topic, group)

	// --- Consume loop ---
	for {
		select {
		case <-ctx.Done():
			log.Println("shutting down consumer...")
			return
		default:
			msg, err := r.ReadMessage(ctx)
			if err != nil {
				if ctx.Err() != nil { // shutting down
					return
				}
				log.Printf("kafka read error: %v", err)
				continue
			}

			var o domain.Order
			if err := json.Unmarshal(msg.Value, &o); err != nil {
				log.Printf("json unmarshal error: %v", err)
				continue
			}

			// Domain validations + materialization
			if err := handler.Handle(ctx, o); err != nil {
				log.Printf("handle error (orderId=%s): %v", o.OrderID, err)
				continue
			}
		}
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
