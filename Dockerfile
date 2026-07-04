# Multi-stage build: static binary into a distroless image. The binary is
# CGO-free, so the runtime layer carries nothing but the program and the
# scenario suite (for `sim run` / `demo` inside a container).
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath \
      -ldflags "-s -w -X github.com/FocalChord/buildflow/internal/version.Version=${VERSION}" \
      -o /out/buildflow ./cmd/buildflow

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/buildflow /usr/local/bin/buildflow
COPY --from=build /src/scenarios /scenarios
USER nonroot
ENTRYPOINT ["/usr/local/bin/buildflow"]
