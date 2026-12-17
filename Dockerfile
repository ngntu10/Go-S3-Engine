# Multi-stage build for s3server and storagenode
FROM golang:alpine AS builder

WORKDIR /src
ENV GOTOOLCHAIN=auto

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

RUN CGO_ENABLED=0 go build -trimpath -o /out/s3server ./cmd/s3server \
 && CGO_ENABLED=0 go build -trimpath -o /out/storagenode ./cmd/storagenode

FROM alpine:3.21

RUN apk add --no-cache ca-certificates
COPY --from=builder /out/s3server /usr/local/bin/s3server
COPY --from=builder /out/storagenode /usr/local/bin/storagenode

ENTRYPOINT ["/usr/local/bin/s3server"]
