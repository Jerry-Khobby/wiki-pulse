# syntax=docker/dockerfile:1.7
#
# Shared multi-stage build for the Go services (ingestor, consumer, api).
# Pick the service with a build arg:
#   docker build --build-arg SERVICE=ingestor -t wiki-pulse/ingestor .
#
# Works with either layout:
#   - one go.mod at the repo root, with main packages in ./ingestor, ./consumer, ./api
#   - a separate go.mod inside each service folder

ARG GO_VERSION=1.23

FROM golang:${GO_VERSION}-alpine AS build
ARG SERVICE
RUN test -n "$SERVICE" || (echo "SERVICE build arg is required (ingestor|consumer|api)" && false)

WORKDIR /src
COPY . .

WORKDIR /src/${SERVICE}
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/app .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/app /app
USER nonroot:nonroot
ENTRYPOINT ["/app"]
