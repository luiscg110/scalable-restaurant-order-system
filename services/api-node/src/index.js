import express from "express";
import { Kafka } from "kafkajs";
import { MongoClient } from "mongodb";
import Ajv from "ajv";
import addFormats from "ajv-formats";
import fs from "fs";
import path from "path";
import Redis from "ioredis";
import { fileURLToPath } from "url";

const {
  KAFKA_BROKERS = "redpanda:9092",
  MONGO_URL = "mongodb://mongodb:27017",
  MONGO_DB = "orders",
  PORT = 3000,
  ORDERS_TOPIC = "orders.v1",
  REDIS_URL = "redis://redis:6379",
} = process.env;

// Resolve current dir (ESM)
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
app.use(express.json());

// Kafka producer
const kafka = new Kafka({ brokers: KAFKA_BROKERS.split(",") });
const producer = kafka.producer();

// MongoDB client
const mongoClient = new MongoClient(MONGO_URL);
await mongoClient.connect();
const db = mongoClient.db(MONGO_DB);

// (Índices: ahora los crea el consumer Go; aquí no creamos ninguno)

// Optional Redis cache
const redis = new Redis(REDIS_URL);

// JSON schema validator
const ajv = new Ajv({ allErrors: true, removeAdditional: true });
addFormats(ajv); // enable date-time validation
const schemaPath = path.join(__dirname, "schema", "order_event.schema.json");
const schema = JSON.parse(fs.readFileSync(schemaPath, "utf8"));
const validate = ajv.compile(schema);

await producer.connect();

// Utility: safe date parsing
function parseISOOrBad(s) {
  const d = new Date(s);
  return Number.isNaN(d.getTime()) ? null : d;
}

// Utility: invalidate Redis cache for recent orders
async function invalidateRecentCache(restaurantId) {
  const stream = redis.scanStream({ match: `recent:${restaurantId}:*`, count: 100 });
  const pipeline = redis.pipeline();
  stream.on("data", (keys) => {
    keys.forEach((k) => pipeline.del(k));
  });
  await new Promise((resolve) => stream.on("end", resolve));
  await pipeline.exec();
}

// Health check
app.get("/health", (_, res) => res.json({ ok: true }));

// Ingest orders and publish to Kafka
app.post("/orders", async (req, res) => {
  const payload = req.body;

  if (!validate(payload)) {
    return res.status(400).json({ error: "Invalid order", details: validate.errors });
  }

  // Partition by restaurantId to keep per-restaurant ordering
  await producer.send({
    topic: ORDERS_TOPIC,
    messages: [{ key: String(payload.restaurantId), value: JSON.stringify(payload) }],
  });

  // Invalidate cache for recent orders of this restaurant
  await invalidateRecentCache(payload.restaurantId);

  res.status(202).json({ status: "queued" });
});

// Dashboard: recent orders by restaurant
app.get("/dashboard/:restaurantId/recent", async (req, res) => {
  const { restaurantId } = req.params;
  const limit = parseInt(req.query.limit || "20", 10);

  const cacheKey = `recent:${restaurantId}:${limit}`;
  const cached = await redis.get(cacheKey);
  if (cached) return res.json(JSON.parse(cached));

  const orders = await db
    .collection("orders")
    .find({ restaurantId })
    .sort({ createdAt: -1 })
    .limit(limit)
    .toArray();

  await redis.set(cacheKey, JSON.stringify(orders), "EX", 30);
  res.json(orders);
});

// Dashboard: daily aggregates (reads from materialized collection)
app.get("/dashboard/:restaurantId/daily-aggregates", async (req, res) => {
  const { restaurantId } = req.params;
  const start = parseISOOrBad(req.query.from);
  const end = parseISOOrBad(req.query.to);

  if (!start || !end || start > end) {
    return res.status(400).json({ error: "Invalid date range (use ISO strings)" });
  }

  const rows = await db.collection("orders_daily")
    .find({
      restaurantId,
      day: { $gte: start, $lte: end }
    })
    .sort({ day: 1 })
    .toArray();

  res.json(rows.map(r => ({
    day: r.day,
    totalOrders: r.totalOrders || 0,
    revenue: r.revenue || 0
  })));
});

// Dashboard: most popular items across all restaurants (from materialized view)
app.get("/dashboard/popular-items", async (req, res) => {
  const limit = parseInt(req.query.limit || "10", 10);
  const start = parseISOOrBad(req.query.from);
  const end = parseISOOrBad(req.query.to);

  if (!start || !end || start > end) {
    return res.status(400).json({ error: "Invalid date range (use ISO strings)" });
  }

  const pipeline = [
    { $match: { day: { $gte: start, $lte: end } } },
    {
      $group: {
        _id: "$itemId",
        quantitySold: { $sum: "$quantitySold" },
        revenue: { $sum: "$revenue" }
      }
    },
    { $sort: { quantitySold: -1 } },
    { $limit: limit }
  ];

  const result = await db.collection("orders_items_daily_mv").aggregate(pipeline).toArray();
  res.json(result.map(r => ({
    itemId: r._id,
    quantitySold: r.quantitySold || 0,
    revenue: r.revenue || 0
  })));
});

// Graceful shutdown
process.on("SIGTERM", async () => {
  try { await producer.disconnect(); } catch {}
  try { await mongoClient.close(); } catch {}
  try { await redis.quit(); } catch {}
  process.exit(0);
});

app.listen(PORT, () => {
  console.log(`API listening on :${PORT}`);
});
