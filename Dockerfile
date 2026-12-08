# Digest pins (2026-11-24, review low): golang:1.27-alpine and
# distroless/static-debian12:nonroot index digests; bump by re-resolving the
# tags, not by silently re-pulling.
FROM --platform=$BUILDPLATFORM golang@sha256:6c84d962396dfb090cedb41e7ec9e9f979888641bb159a317a2bcb11c4f99bd5 AS build
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/root/.cache/go-build go mod download
COPY . .
# One build step for every cmd/* binary (they are named after their
# directory), with a cache mount and -trimpath: eight separate RUNs rebuilt
# the whole module serially with no cache (review low).
RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM gcr.io/distroless/static-debian12@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab AS runtime
USER nonroot
COPY --from=build /out/api /api
COPY --from=build /out/mockworker /mockworker
COPY --from=build /out/scheduler /scheduler
COPY --from=build /out/adapter /adapter
COPY --from=build /out/vllmworker /vllmworker
COPY --from=build /out/fakegpu /fakegpu
COPY --from=build /out/traffic /traffic
COPY --from=build /out/datasets /datasets
EXPOSE 8080
ENTRYPOINT ["/api"]
