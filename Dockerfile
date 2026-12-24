FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /order-service ./cmd/order-service

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app
COPY --from=build /order-service /order-service
COPY web ./web
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/order-service"]
