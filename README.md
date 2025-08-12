# Demo: Scalable Restaurant Order System (Node.js + Kafka/Redpanda + Go + MongoDB + Redis)

**Architecture (data flow)**

```
Client → Node API (validates + publishes event) → Kafka (Redpanda)
→ Go Consumer (business validation + persist) → MongoDB
Reads (dashboard) → Node API → MongoDB (cached with Redis)
```

---

## 0) Requirements

- Docker Desktop with Docker Compose.
- Free ports: 3000 (API), 8080 (Kafka UI), 8081 (Mongo Express), 6379 (Redis), 27017 (Mongo), 9092/19092/9644 (Redpanda).
- Postman (recommended) or curl.

> Everything runs in containers; you do **not** need Node/Go/Mongo installed locally.

---

## 1) Project structure

```
.
├─ infra/
│  └─ docker-compose.yml
├─ services/
│  ├─ api-node/
│  │  ├─ Dockerfile
│  │  ├─ package.json  (ajv, ajv-formats, express, kafkajs, mongodb, ioredis)
│  │  ├─ package-lock.json
│  │  └─ src/
│  │     ├─ index.js
│  │     └─ schema/order_event.schema.json
│  └─ consumer-go/
│     ├─ Dockerfile
│     └─ (Go code + go.mod + go.sum)
```

---

## 2) Start everything

Open a terminal in `infra/`:

```powershell
# Clean restart (optional, recommended the first time)
docker compose down -v

# Build + start
docker compose up -d --build

# Check status
docker compose ps
```

Services:
- API: http://localhost:3000
- Kafka UI: http://localhost:8080
- Mongo Express: http://localhost:8081 (user: admin / pass: admin)

---

## 3) Quick checks

### 3.1 API health
- GET http://localhost:3000/health  →  {"ok":true}

PowerShell:
```powershell
Invoke-RestMethod http://localhost:3000/health
```

### 3.2 Redpanda (broker & topic)
```powershell
docker compose exec redpanda rpk cluster info
docker compose exec redpanda rpk topic list
# You should see: orders.v1
```

---

## 4) End-to-end test (POST → Kafka → Consumer → Mongo)

### 4.1 Create an order (Postman)
- Method: POST
- URL: http://localhost:3000/orders
- Header: Content-Type: application/json
- Body (raw JSON):
```json
{
  "restaurantId": "r-1",
  "orderId": "o-1001",
  "createdAt": "2025-08-12T17:15:00Z",
  "items": [
    { "itemId": "burger", "quantity": 2, "value": 30000 },
    { "itemId": "soda",   "quantity": 1, "value": 5000 }
  ],
  "orderValue": 35000
}
```
Expected response: 202 {"status":"queued"}

> If you get 400 Invalid order, make sure orderValue and value per item are present (required by the schema).

### 4.2 See the message in Kafka
```powershell
docker compose exec redpanda rpk topic consume orders.v1 -n 1
```

### 4.3 Check consumption (group & lag)
```powershell
docker compose exec redpanda rpk group list
docker compose exec redpanda rpk group describe order-consumers
# TOTAL-LAG ~ 0 a few seconds later
```

### 4.4 Check the document in MongoDB
```powershell
docker compose exec mongodb mongosh orders --eval "db.orders.find({ orderId: 'o-1001' }).pretty()"
```

---

## 5) Dashboard endpoints (reads)

### 5.1 Recent orders by restaurant
- GET http://localhost:3000/dashboard/r-1/recent?limit=10

### 5.2 Daily aggregates by restaurant
- GET http://localhost:3000/dashboard/r-1/daily-aggregates?from=2025-08-10T00:00:00Z&to=2025-08-13T00:00:00Z

### 5.3 Popular items (global)
- GET http://localhost:3000/dashboard/popular-items?from=2025-08-10T00:00:00Z&to=2025-08-13T00:00:00Z&limit=10

> If orders_items_daily_mv is empty (demo only), you can backfill in Mongo:
```javascript
db.orders.aggregate([
  { $unwind: "$items" },
  { $set: {
      day: { $dateTrunc: { date: "$createdAt", unit: "day" } },
      itemId: "$items.itemId",
      quantity: "$items.quantity",
      lineValue: "$items.value"
  }},
  { $group: {
      _id: { day: "$day", itemId: "$itemId" },
      quantitySold: { $sum: "$quantity" },
      revenue: { $sum: "$lineValue" }
  }},
  { $project: { _id: 0, day: "$_id.day", itemId: "$_id.itemId", quantitySold: 1, revenue: 1 } },
  { $merge: { into: "orders_items_daily_mv", on: ["day","itemId"], whenMatched: "replace", whenNotMatched: "insert" } }
])
```

---

## 6) Useful commands

```powershell
# Stop everything + remove anonymous volumes
docker compose down -v

# Rebuild a service without cache
docker compose build --no-cache api-node
docker compose build --no-cache consumer-go

# Start everything in background
docker compose up -d

# Logs
docker compose logs -f api-node
docker compose logs -f consumer-go

# Offsets/lag
docker compose exec redpanda rpk group describe order-consumers

# Read from the beginning (reset offsets)
docker compose exec redpanda rpk group seek order-consumers -t orders.v1 -p 0 -o start