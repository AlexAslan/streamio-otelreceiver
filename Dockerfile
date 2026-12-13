# The release workflow builds this from the linux archives it has just made, so the image holds the very
# binaries attached to the release. TARGETARCH is set by buildx.
FROM gcr.io/distroless/static-debian12:nonroot

ARG TARGETARCH
COPY linux_${TARGETARCH}/otelcol-streamio /otelcol-streamio

USER 65532:65532
ENTRYPOINT ["/otelcol-streamio"]
CMD ["--config=/etc/otelcol/config.yaml"]
