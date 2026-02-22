FROM golang:1.22-alpine AS builder
WORKDIR /app
COPY go.mod ./
COPY . .
RUN go mod tidy && go build -o server ./cmd/server

FROM alpine:3.20
WORKDIR /app
COPY --from=builder /app/server /app/server
COPY configs/config.example.yaml /app/configs/config.yaml
EXPOSE 8080 9090
CMD ["/app/server", "-config", "/app/configs/config.yaml"]
