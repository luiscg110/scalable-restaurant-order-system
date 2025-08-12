package infra

import (
	"context"

	domain "github.com/luiscg110/scalable-restaurant-order-system/services/consumer-go/domain"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type MongoRepo struct {
	db            *mongo.Database
	ordersCol     *mongo.Collection
	ordersDaily   *mongo.Collection
	itemsDailyMV  *mongo.Collection
}

func NewMongoRepo(ctx context.Context, db *mongo.Database) *MongoRepo {
	r := &MongoRepo{
		db:           db,
		ordersCol:    db.Collection("orders"),
		ordersDaily:  db.Collection("orders_daily"),
		itemsDailyMV: db.Collection("orders_items_daily_mv"),
	}

	// Ensure indexes (idempotent)
	_, _ = r.ordersCol.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "restaurantId", Value: 1}, {Key: "createdAt", Value: -1}}},
		{Keys: bson.D{{Key: "orderId", Value: 1}}, Options: options.Index().SetUnique(true)},
	})
	_, _ = r.ordersDaily.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "restaurantId", Value: 1}, {Key: "day", Value: 1}}, Options: options.Index().SetUnique(true)},
	})
	_, _ = r.itemsDailyMV.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "day", Value: 1}, {Key: "itemId", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "itemId", Value: 1}}},
	})

	return r
}

func (r *MongoRepo) UpsertOrder(ctx context.Context, o domain.Order) error {
	_, err := r.ordersCol.UpdateOne(
		ctx,
		bson.M{"orderId": o.OrderID},
		bson.M{"$set": o},
		options.Update().SetUpsert(true),
	)
	return err
}

func (r *MongoRepo) IncDailyAgg(ctx context.Context, a domain.DailyAgg) error {
	_, err := r.ordersDaily.UpdateOne(
		ctx,
		bson.M{"restaurantId": a.RestaurantID, "day": a.Day},
		bson.M{"$inc": bson.M{"totalOrders": a.TotalOrders, "revenue": a.Revenue}},
		options.Update().SetUpsert(true),
	)
	return err
}

func (r *MongoRepo) IncItemDailyAgg(ctx context.Context, a domain.ItemDailyAgg) error {
	_, err := r.itemsDailyMV.UpdateOne(
		ctx,
		bson.M{"itemId": a.ItemID, "day": a.Day},
		bson.M{"$inc": bson.M{"quantitySold": a.QuantitySold, "revenue": a.Revenue}},
		options.Update().SetUpsert(true),
	)
	return err
}
