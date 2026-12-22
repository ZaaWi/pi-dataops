# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM node:22-alpine AS ui
WORKDIR /src/ui
COPY ui/package.json ui/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY ui/index.html ui/tsconfig.json ui/vite.config.ts ./
COPY ui/src/ ./src/
RUN npm run build

FROM --platform=$BUILDPLATFORM golang:1.25-alpine AS build
WORKDIR /src/dataops
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ ./cmd/
COPY internal/ ./internal/
COPY ui/assets.go ./ui/
COPY --from=ui /src/ui/dist ./ui/dist
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /dataops ./cmd/dataops

FROM alpine:3.23
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app
COPY --from=build /dataops /usr/local/bin/dataops
COPY contracts/ ./contracts/
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/dataops"]
CMD ["serve", "-listen", ":8080"]
