# In-cluster runner for the request check: the Actions runner plus what run_check.py needs (oc, python3, PyYAML).
# Built by .github/workflows/runner-image.yml. Bump IMAGE_VERSION to publish a new tag.
ARG RUNNER_VERSION=2.338.2
FROM ghcr.io/actions/actions-runner:${RUNNER_VERSION}

ARG IMAGE_VERSION=2.338.2-1
# Match the cluster's minor version, for example stable-4.18.
ARG OC_CHANNEL=stable

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-yaml curl ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && cd /tmp \
 && base="https://mirror.openshift.com/pub/openshift-v4/x86_64/clients/ocp/${OC_CHANNEL}" \
 && curl -fsSLO "$base/openshift-client-linux.tar.gz" \
 && curl -fsSL "$base/sha256sum.txt" | grep ' openshift-client-linux.tar.gz$' | sha256sum -c - \
 && tar -xzf openshift-client-linux.tar.gz -C /usr/local/bin oc \
 && rm -f openshift-client-linux.tar.gz \
 && oc version --client

USER runner
