FROM node:22-alpine AS web-builder
WORKDIR /src/web
COPY web/package.json web/package-lock.json* ./
RUN if [ -f package-lock.json ]; then npm ci; else npm install; fi
COPY web/ ./
RUN npm run typecheck && npm run build

FROM golang:1.26-alpine AS go-builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/migration-engine ./cmd/engine

FROM alpine:3.21
RUN apk add --no-cache tzdata \
    && addgroup -S appgroup && adduser -S appuser -G appgroup \
    && mkdir -p /app/data \
    && chown -R appuser:appgroup /app
WORKDIR /app
COPY --from=go-builder /out/migration-engine /app/migration-engine
COPY --from=web-builder /src/web/dist /app/web/dist
USER appuser

ENV PORT=8080 \
    DATA_DIR=/app/data \
    DATABASE_URL=sqlite:///app/data/migration.db \
    SEED_DEMO_TRAFFIC=true

EXPOSE 8080
CMD ["/app/migration-engine"]
