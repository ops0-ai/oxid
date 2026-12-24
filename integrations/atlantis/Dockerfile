# Atlantis with oxid: the oxid release binary, checked against its .sha256 and its keyless
# signature (made by ops0-ai/oxid's release.yml at that tag), and repos.yaml as the server's
# repo config.
#   docker build -t atlantis-oxid --build-arg OXID_VERSION=v0.11.2 .
# OXID_VERSION must be v0.10.0 or later (earlier releases are not signed). Both images are
# pinned by digest: change a tag and its digest together.
ARG ATLANTIS_IMAGE=ghcr.io/runatlantis/atlantis:v0.50.0@sha256:83570c831dd301871704b02375a20914a2d14cdb3192ea66170877e4aad05832
ARG COSIGN_IMAGE=ghcr.io/sigstore/cosign/cosign:v3.1.7@sha256:14c59b6bf8c81a92558aef3628978860e0ca4997797cff8d1bb363d61266134d

FROM ${COSIGN_IMAGE} AS cosign

# Download and verify in a stage of its own: only the verified binary leaves it.
FROM ${ATLANTIS_IMAGE} AS verify
ARG OXID_VERSION=v0.11.2
ARG TARGETARCH
USER root
COPY --from=cosign /ko-app/cosign /usr/local/bin/cosign
RUN set -eu; \
    asset="oxid-linux-musl-${TARGETARCH:-amd64}.tar.gz"; \
    url="https://github.com/ops0-ai/oxid/releases/download/${OXID_VERSION}/${asset}"; \
    mkdir /oxid; \
    cd /oxid; \
    wget -q "$url" "$url.sha256" "$url.sigstore.json"; \
    sha256sum -c "$asset.sha256"; \
    cosign verify-blob --bundle "$asset.sigstore.json" \
      --certificate-identity "https://github.com/ops0-ai/oxid/.github/workflows/release.yml@refs/tags/${OXID_VERSION}" \
      --certificate-oidc-issuer https://token.actions.githubusercontent.com "$asset"; \
    tar -xzf "$asset" oxid; \
    ./oxid version

FROM ${ATLANTIS_IMAGE}
COPY --from=verify /oxid/oxid /usr/local/bin/oxid
COPY repos.yaml /etc/atlantis/repos.yaml
ENV ATLANTIS_REPO_CONFIG=/etc/atlantis/repos.yaml
# Atlantis will not start without a Terraform-family binary, though the oxid workflow never runs
# it: let it fetch OpenTofu once at startup (oxid's `version` is not what Atlantis parses).
ENV ATLANTIS_DEFAULT_TF_DISTRIBUTION=opentofu ATLANTIS_DEFAULT_TF_VERSION=1.11.5
