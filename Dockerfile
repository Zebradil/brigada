FROM --platform=$BUILDPLATFORM golang:1.27 AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags='-s -w' -o /out/brigada ./cmd/brigada

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /out/brigada /brigada
ENTRYPOINT ["/brigada"]
