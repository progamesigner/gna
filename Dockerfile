# syntax=docker/dockerfile:1

FROM golang:1.27.5-trixie AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY VERSION ./VERSION
COPY cmd ./cmd
COPY internal ./internal
COPY LICENSE /out/licenses/
RUN mkdir /out/licenses/go && cp "$(go env GOROOT)/LICENSE" "$(go env GOROOT)/PATENTS" /out/licenses/go/
RUN go mod vendor -o /tmp/vendor && cd /tmp/vendor \
 && find . -type f \( -name 'LICEN[CS]E*' -o -name 'COPYING*' -o -name 'NOTICE*' -o -name 'PATENTS*' \) -exec cp --parents {} /out/licenses/ \;
# modernc.org/sqlite is pure Go, so the binary is static and needs no libc.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=v$(cat VERSION)" -o /out/gna ./cmd/gna
RUN mkdir /out/data

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /out/gna /gna
COPY --from=build /out/licenses /licenses
# A new volume takes the owner of this directory, and nonroot has to create the database in it.
COPY --from=build --chown=65532:65532 /out/data /data
# The default SQLite file lives on a volume: run one replica. A postgres:// URL lifts that.
VOLUME /data
ENV GNA_DATABASE_URL=/data/gna.db
USER nonroot:nonroot
ENTRYPOINT ["/gna"]
