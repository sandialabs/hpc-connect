#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR=$(dirname "$(readlink -f "$0")")
IMAGE=${IMAGE:-ghcr.io/sandialabs/canary-pbs:latest}
BASE_IMAGE=${BASE_IMAGE:-pbspro/pbspro:latest}
BRANCH_NAME=${BRANCH_NAME:-main}
PUSH=${PUSH:-0}

echo "Building $IMAGE from $BASE_IMAGE"
podman build --build-arg BASE_IMAGE="$BASE_IMAGE" --file "$SCRIPT_DIR/Dockerfile" --tag "$IMAGE" "$SCRIPT_DIR"

if [ "$PUSH" = "1" ]; then
  echo "Pushing $IMAGE"
  podman push "$IMAGE"
fi

podman run --rm --user root -h pbs \
  -v "$SCRIPT_DIR/test.sh:/tmp/testing/test.sh" \
  -v "$SCRIPT_DIR/../check_job_status.py:/tmp/testing/check_job_status.py" \
  -e BRANCH_NAME="$BRANCH_NAME" \
  -e PBS_START_MOM=1 \
  "$IMAGE" /tmp/testing/test.sh
