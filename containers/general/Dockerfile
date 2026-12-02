FROM golang:1.27.4-bookworm AS builder

ADD . .
ENV GOPATH=/
# The release version, reported with a crash. Empty in a development build.
ARG ADAPTER_VERSION=""
RUN go build -v -ldflags "-X main.adapterVersion=${ADAPTER_VERSION}" ./containers/general/ && cp general / && chmod +x /general

FROM gcr.io/distroless/base:latest

WORKDIR /
COPY --from=builder /general /

ENTRYPOINT [ "/general" ]