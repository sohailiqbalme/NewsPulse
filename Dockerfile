# newspulsed — generalized evidence-only stock-news scraper service.
# Build:  docker build -t newspulse .
# Run:    docker run -p 8080:8080 -v newspulse-data:/data \
#           -e NEWSPULSE_API_KEY=<redacted> \
#           -v "$PWD/config.yaml:/config.yaml:ro" newspulse -config /config.yaml
# Binding :8080 without an API key is refused unless
# NEWSPULSE_ALLOW_INSECURE=1 is set explicitly.

FROM golang:1.26-alpine AS build
# gcc + musl-dev: the SQLite driver (mattn/go-sqlite3) uses cgo.
RUN apk add --no-cache gcc musl-dev
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=1 go build -trimpath -ldflags="-s -w" -o /out/newspulsed ./cmd/newspulsed

FROM alpine:3.22
RUN apk add --no-cache ca-certificates \
 && addgroup -S newspulse && adduser -S newspulse -G newspulse \
 && mkdir -p /data && chown newspulse:newspulse /data
COPY --from=build /out/newspulsed /usr/local/bin/newspulsed
USER newspulse
ENV NEWSPULSE_ADDR=:8080 \
    NEWSPULSE_DB=/data/newspulse.db \
    NEWSPULSE_POLL_INTERVAL=5m \
    NEWSPULSE_RESPECT_ROBOTS=true
VOLUME ["/data"]
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s \
  CMD wget -qO- http://127.0.0.1:8080/healthz || exit 1
ENTRYPOINT ["/usr/local/bin/newspulsed"]
