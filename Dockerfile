# The collie server as a container image: see cmd/collieserver for what it
# does and for the environment variables that configure it.

FROM golang:1.26-bookworm AS build
WORKDIR /src
ENV CGO_ENABLED=0
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -ldflags="-s -w" -o /out/collieserver ./cmd/collieserver

# The server is one static binary, so the image holds nothing else: no shell
# and no package manager. This base image only adds the CA certificates, which
# a TLS connection to PostgreSQL needs, and a user that is not root.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/collieserver /collieserver
EXPOSE 8080
ENTRYPOINT ["/collieserver"]
