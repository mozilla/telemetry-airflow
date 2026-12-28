#!/usr/bin/env bash

# Publish the generated mozilla-pipeline-schemas to Google Artifact Registry
# (GAR), both as a generic tarball and as an OCI image.
#
# Required environment variables (set by the probe_scraper DAG):
#   MPS_REPO_URL, MPS_BRANCH, GCP_PROJECT, GAR_LOCATION, GAR_REPOSITORY,
#   GENERIC_REPOSITORY, GAR_IMAGE, CRANE_VERSION

set -euo pipefail

# Ensure git/curl are available
if ! command -v git >/dev/null || ! command -v curl >/dev/null; then
  apt-get update
  apt-get install -y --no-install-recommends git curl ca-certificates
fi

# Install crane for daemonless OCI image builds/pushes.
curl -sSL "https://github.com/google/go-containerregistry/releases/download/${CRANE_VERSION}/go-containerregistry_Linux_x86_64.tar.gz" \
  | tar -xz -C /usr/local/bin crane

workdir="$(mktemp -d)"

# Clone the published schemas (public repo, HTTPS, no credentials needed)
git clone --depth 1 --branch "${MPS_BRANCH}" "${MPS_REPO_URL}" "${workdir}/mozilla-pipeline-schemas"
cd "${workdir}/mozilla-pipeline-schemas"
short_ref="$(git rev-parse --short=10 HEAD)"
commit_time="$(git show -s --format=%cI HEAD)"

# Build the schemas tarball (matches the deploy-artifacts.yml git archive)
mkdir -p "${workdir}/image-context"
git archive --format tgz --prefix mozilla-pipeline-schemas/ \
  -o "${workdir}/image-context/schemas.tar.gz" HEAD schemas/

# Upload the tarball to the generic Artifact Registry repository
if ! gcloud artifacts generic upload \
  --location="${GAR_LOCATION}" \
  --project="${GCP_PROJECT}" \
  --repository="${GENERIC_REPOSITORY}" \
  --package="${GAR_IMAGE}" \
  --version="${short_ref}" \
  --source="${workdir}/image-context/schemas.tar.gz" 2> "${workdir}/upload_err.log"; then
  if grep -qi "already exists" "${workdir}/upload_err.log"; then
    echo "Generic artifact version ${short_ref} already exists, skipping upload."
  else
    cat "${workdir}/upload_err.log" >&2
    exit 1
  fi
fi

# Build and push the OCI image only if this ref hasn't been published yet
image="${GAR_LOCATION}-docker.pkg.dev/${GCP_PROJECT}/${GAR_REPOSITORY}/${GAR_IMAGE}"
if gcloud artifacts docker images describe "${image}:${short_ref}" >/dev/null 2>&1; then
  echo "Image ${image}:${short_ref} already exists, skipping build/push."
else
  # Authenticate crane to GAR using the pod's workload-identity service account
  crane auth login -u oauth2accesstoken -p "$(gcloud auth print-access-token)" \
    "${GAR_LOCATION}-docker.pkg.dev"

  # Build a busybox image containing /schemas.tar.gz and push it (tag + latest)
  # FIXME switch back to FROM-scratch if
  # https://mozilla-hub.atlassian.net/jira/browse/MZCLD-3460 is ever
  # implemented
  cd "${workdir}/image-context"
  tar -cf layer.tar schemas.tar.gz
  crane append --platform linux/amd64 -b busybox:1.38.0 -f layer.tar -t "${image}:${short_ref}"

  # Argo CD Image Updater picks the newest image by creation time
  # https://argocd-image-updater.readthedocs.io/en/stable/basics/update-strategies/
  crane config "${image}:${short_ref}" \
    | python3 -c 'import json, sys; print(json.dumps(json.load(sys.stdin) | {"created": sys.argv[1]}))' "${commit_time}" \
    | crane edit config "${image}:${short_ref}"

  crane tag "${image}:${short_ref}" latest
fi
