# -------- Build stage --------
FROM golang:1.22-alpine AS build
WORKDIR /app

# Cache deps first
COPY go.mod go.sum ./
RUN go mod download

# Copy source
COPY . .

# Build static binary
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o consumer ./cmd/consumer

# -------- Runtime stage --------
FROM alpine:3.20
WORKDIR /app
COPY --from=build /app/consumer /app/consumer

# Non-root (opcional)
RUN adduser -D appuser
USER appuser

ENTRYPOINT ["/app/consumer"]
