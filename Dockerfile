# Builds all three binaries into one image. The chaos-controller spawns
# worker processes as its own OS children (never as separate containers —
# that's what gives it the exact PIDs it signals), so there's no separate
# worker-only image: chaos and verify are this same image with different
# commands (see docker-compose.yml).
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/worker ./cmd/worker \
 && CGO_ENABLED=0 go build -o /out/chaos-controller ./cmd/chaos-controller \
 && CGO_ENABLED=0 go build -o /out/verify ./cmd/verify

# CGO_ENABLED=0 matches modernc.org/sqlite's pure-Go, no-cgo design, so a
# plain Alpine base (not a cgo-capable glibc image) is all the final stage
# needs. Alpine over scratch/distroless so there's a shell for debugging.
FROM alpine:3.20
COPY --from=build /out/ /app/
