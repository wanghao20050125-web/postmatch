FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/server ./cmd/server \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/mockdeps ./cmd/mockdeps \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/loadgen ./cmd/loadgen \
 && mkdir -p /data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /usr/local/bin/
# distroless runs as uid 65532: the data dir must be writable by it, otherwise
# SQLite cannot create the database on a fresh volume.
COPY --from=build --chown=65532:65532 /data /data
VOLUME /data
EXPOSE 8080 9090
ENTRYPOINT ["/usr/local/bin/server"]
CMD ["-addr", ":8080", "-db", "/data/postmatch.db"]
