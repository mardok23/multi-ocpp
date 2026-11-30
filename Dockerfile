# Build stage
FROM --platform=$BUILDPLATFORM golang:1.22-alpine AS build

ARG TARGETOS
ARG TARGETARCH

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/multi-ocpp .

# Runtime stage
FROM alpine:3.20

RUN apk add --no-cache ca-certificates && \
    addgroup -S multi-ocpp && adduser -S -G multi-ocpp multi-ocpp

WORKDIR /app
COPY --from=build --chown=multi-ocpp:multi-ocpp /out/multi-ocpp /app/multi-ocpp

USER multi-ocpp
EXPOSE 8887

ENTRYPOINT ["/app/multi-ocpp"]
CMD ["-config", "/app/config/config.json"]
