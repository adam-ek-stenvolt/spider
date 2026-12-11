# Build compile container
FROM golang:1.27 as build-env
WORKDIR /go/src/app
COPY go.mod go.sum ./
RUN go mod download
ADD . /go/src/app
# static binary: the run container's glibc may be older than the build container's
RUN CGO_ENABLED=0 go build -o /go/bin/app .

# Build run container
FROM gcr.io/distroless/base
COPY --from=build-env /go/bin/app /
# 8080/tcp: plain HTTP and ws:// (the default, e.g. on App Platform).
# With -domain: 80/tcp (Let's Encrypt challenge, redirect to https),
# 443/tcp (wss://) and 443/udp (WebTransport).
EXPOSE 8080/tcp 80/tcp 443/tcp 443/udp
CMD ["/app"]
