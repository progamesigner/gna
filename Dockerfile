# syntax=docker/dockerfile:1

FROM golang:1.27.5-trixie AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
# modernc.org/sqlite is pure Go, so the binary is static and needs no libc.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/gna ./cmd/gna

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /out/gna /gna
# The default SQLite file lives on a volume: run one replica. A postgres:// URL lifts that.
VOLUME /data
ENV GNA_DATABASE_URL=/data/gna.db \
    GNA_SUBSCRIPTIONS_DIR=/config/subscriptions \
    GNA_SUBSCRIPTIONS_IDENTITY=""
USER nonroot:nonroot
ENTRYPOINT ["/gna"]
