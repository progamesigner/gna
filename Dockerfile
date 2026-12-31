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
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/dbmate github.com/amacneil/dbmate/v2
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=v$(cat VERSION)" -o /out/gna ./cmd/gna

FROM gcr.io/distroless/static-debian13:nonroot
COPY migrations /migrations
COPY --from=build /out/dbmate /dbmate
COPY --from=build /out/gna /gna
COPY --from=build /out/licenses /licenses
USER nonroot:nonroot
ENTRYPOINT ["/gna"]
