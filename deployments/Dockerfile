# ---- build stage ----
FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/ghostguard ./cmd/ghostguard

# ---- runtime stage ----
FROM gcr.io/distroless/static-debian12
COPY --from=build /out/ghostguard /ghostguard
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/ghostguard"]
