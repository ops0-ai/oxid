# The oxid image (design 0007, section 9.1): the release's static musl binary on alpine.
# Not distroless: module sources over git need git and ssh, and local-exec needs /bin/sh.
#
# Built by .github/workflows/release.yml from the musl tarballs, laid out as
#   dist/amd64/oxid  dist/arm64/oxid
# Locally: put a linux musl binary at dist/<arch>/oxid, then `docker build -t oxid .`
FROM alpine:3.23@sha256:469c9ea410b9215eaee7976ba6c0639039b444be8e5d638f7abbada189971eb2

ARG TARGETARCH
RUN apk add --no-cache ca-certificates git openssh-client \
    && adduser -D -u 10001 -h /home/oxid oxid \
    && mkdir /work && chown oxid:oxid /work
COPY --chmod=0755 dist/${TARGETARCH}/oxid /usr/local/bin/oxid

USER oxid
WORKDIR /work
ENTRYPOINT ["oxid"]
