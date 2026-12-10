# syntax=docker/dockerfile:1
FROM docker.io/library/golang:1.27.4 AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/coredns ./cmd/coredns

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/coredns /coredns
EXPOSE 53 53/udp 8080 9153
ENTRYPOINT ["/coredns"]
