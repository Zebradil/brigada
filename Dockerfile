FROM --platform=$BUILDPLATFORM golang:1.27 AS build
ARG TARGETOS TARGETARCH VERSION
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w -X main.version=$VERSION" \
    -o /out/ ./cmd/brigada ./cmd/brigada-agent

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /out/brigada /out/brigada-agent /
ENTRYPOINT ["/brigada"]
