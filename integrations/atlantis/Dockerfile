# Atlantis with oxid: the checksum-verified oxid release binary, and repos.yaml as the server's
# repo config.
#   docker build -t atlantis-oxid --build-arg OXID_VERSION=v0.10.0 .
ARG ATLANTIS_IMAGE=ghcr.io/runatlantis/atlantis:v0.50.0
FROM ${ATLANTIS_IMAGE}
ARG OXID_VERSION=v0.10.0
ARG TARGETARCH
USER root
RUN set -eu; \
    asset="oxid-linux-musl-${TARGETARCH:-amd64}.tar.gz"; \
    url="https://github.com/ops0-ai/oxid/releases/download/${OXID_VERSION}/${asset}"; \
    cd /tmp; \
    wget -q "$url" "$url.sha256"; \
    sha256sum -c "$asset.sha256"; \
    tar -xzf "$asset" -C /usr/local/bin oxid; \
    rm -f "$asset" "$asset.sha256"; \
    oxid version
USER atlantis
COPY repos.yaml /etc/atlantis/repos.yaml
ENV ATLANTIS_REPO_CONFIG=/etc/atlantis/repos.yaml
# Atlantis will not start without a Terraform-family binary, though the oxid workflow never runs
# it: let it fetch OpenTofu once at startup (oxid's `version` is not what Atlantis parses).
ENV ATLANTIS_DEFAULT_TF_DISTRIBUTION=opentofu ATLANTIS_DEFAULT_TF_VERSION=1.11.5
