FROM golang:1.27.4-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY pkg/grpc-api/go.mod pkg/grpc-api/go.sum ./pkg/grpc-api/
RUN go mod download && cd pkg/grpc-api && go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/node-journal ./cmd/node-journal
RUN mkdir -p /data && chown 65532:65532 /data

FROM scratch
COPY --from=build /out/node-journal /node-journal
COPY --from=build --chown=65532:65532 /data /data
COPY config.example.yaml /etc/node-journal/config.yaml
USER 65532:65532
EXPOSE 9090 9091
ENTRYPOINT ["/node-journal"]
CMD ["-config", "/etc/node-journal/config.yaml"]
