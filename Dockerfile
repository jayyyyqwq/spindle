# syntax=docker/dockerfile:1

# ---- build stage ----
FROM golang:1.27-alpine AS build
WORKDIR /src

# Module files first so the download layer is cached.
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOMAXPROCS=2 go build -p 2 -trimpath -ldflags="-s -w" -o /out/spindle ./cmd/spindle

# ---- runtime stage ----
FROM alpine:3.25
RUN adduser -D -u 10001 app \
 && mkdir /data \
 && chown app /data

COPY --from=build /out/spindle /usr/local/bin/spindle

USER app
VOLUME /data
EXPOSE 9090
ENTRYPOINT ["spindle"]
CMD ["serve", "-dir", "/data", "-addr", ":9090"]
