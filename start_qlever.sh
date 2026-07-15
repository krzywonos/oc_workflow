#!/bin/bash

# SPDX-FileCopyrightText: 2026 Arcangelo Massari <arcangelo.massari@unibo.it>
#
# SPDX-License-Identifier: ISC

set -euo pipefail

NAME="meta-data"
SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
INDEX_DIR="${SCRIPT_DIR}/indices"
RDF_DIR="${SCRIPT_DIR}/dir/output/meta/rdf" # change to dir/output/meta/rdf
OC_META="$(cd "${SCRIPT_DIR}/.." && pwd)/oc_meta"
IMAGE="docker.io/adfreiburg/qlever:commit-5c6a72a"
WORKERS=12
STXXL_MEMORY="50G"

mkdir -p "${INDEX_DIR}"
rm -f "${INDEX_DIR}/${NAME}."*

echo '{"num-triples-per-batch": 10000000, "locale": {"language": "en", "country": "US", "ignore-punctuation": true}}' > "${INDEX_DIR}/${NAME}.settings.json"

uv run --project "${OC_META}" python -m oc_meta.run.migration.stream_nquads "${RDF_DIR}" \
    --mode data --workers "${WORKERS}" | \
docker run --rm -i \
    -u "$(id -u):$(id -g)" \
    -v /etc/localtime:/etc/localtime:ro \
    --mount type=bind,src="${INDEX_DIR}",target=/index \
    -w /index \
    --name "${NAME}.index" \
    --init \
    --ulimit nofile=65536:65536 \
    --entrypoint qlever-index \
    "${IMAGE}" \
    -i "${NAME}" -s "${NAME}.settings.json" \
    -F nq -f - -p on \
    --vocabulary-type on-disk-compressed \
    --stxxl-memory "${STXXL_MEMORY}" \
    2>&1 | tee "${SCRIPT_DIR}/${NAME}.index-log.txt"
