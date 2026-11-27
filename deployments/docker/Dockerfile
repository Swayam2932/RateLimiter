# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.25-alpine AS build
ARG TARGETOS=linux
ARG TARGETARCH
WORKDIR /src
RUN apk add --no-cache ca-certificates
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/ratelimiter ./cmd/server

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/ratelimiter /ratelimiter
COPY configs/rules.yaml /etc/ratelimiter/rules.yaml
USER 65532:65532
EXPOSE 8080 9090
ENTRYPOINT ["/ratelimiter"]
CMD ["--config", "/etc/ratelimiter/rules.yaml", "--addr", ":8080", "--grpc-addr", ":9090"]
