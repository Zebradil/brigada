FROM --platform=$BUILDPLATFORM golang:1.27 AS build
ARG TARGETOS TARGETARCH VERSION
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w -X main.version=$VERSION" \
    -o /out/ ./cmd/brigada ./cmd/brigada-agent

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /out/brigada-agent /
# Not in the root: job pods mount volumes below /brigada.
COPY --from=build /out/brigada /usr/local/bin/
ENTRYPOINT ["/usr/local/bin/brigada"]
