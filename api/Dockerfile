# syntax=docker/dockerfile:1.7
#
# Go REST API. Build args come from .env through docker-compose.yml. Standalone:
#   docker build --build-arg GO_VERSION=1.23 --build-arg PORT=8080 -t wiki-pulse/api ./api

ARG GO_VERSION

FROM golang:${GO_VERSION}-alpine AS build
WORKDIR /src

# Dependencies first, so they stay cached until go.mod/go.sum change
COPY go.mod go.sum* ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go vet ./... \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/api .

FROM gcr.io/distroless/static-debian12:nonroot
ARG PORT
ENV PORT=${PORT}
EXPOSE ${PORT}
COPY --from=build /out/api /api
USER nonroot:nonroot
ENTRYPOINT ["/api"]
