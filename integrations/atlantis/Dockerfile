# Atlantis with oxid: the oxid binary from its image, and repos.yaml as the server's repo config.
#   docker build -t atlantis-oxid --build-arg OXID_IMAGE=ghcr.io/ops0-ai/oxid:v0.10.0 .
ARG OXID_IMAGE=ghcr.io/ops0-ai/oxid:latest
ARG ATLANTIS_IMAGE=ghcr.io/runatlantis/atlantis:v0.50.0
FROM ${OXID_IMAGE} AS oxid
FROM ${ATLANTIS_IMAGE}
COPY --from=oxid /usr/local/bin/oxid /usr/local/bin/oxid
COPY repos.yaml /etc/atlantis/repos.yaml
ENV ATLANTIS_REPO_CONFIG=/etc/atlantis/repos.yaml
# Atlantis will not start without a Terraform-family binary, though the oxid workflow never runs
# it: let it fetch OpenTofu once at startup (oxid's `version` is not what Atlantis parses).
ENV ATLANTIS_DEFAULT_TF_DISTRIBUTION=opentofu ATLANTIS_DEFAULT_TF_VERSION=1.11.5
