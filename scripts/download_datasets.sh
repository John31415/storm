#!/usr/bin/env bash
#
# Download the datasets required by STORM.
# Usage: ./scripts/download_datasets.sh
#
# The files are left with the naming convention of the course (<dataset>-<split>.<ext>),
# which is what the API, the tests and the experiments expect, e.g.
#   datasets/digit-recognizer/digit-recognizer-train.csv
#
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
if [[ "$(basename -- "${SCRIPT_DIR}")" == "scripts" ]]; then
    PROJECT_ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
else
    PROJECT_ROOT="${SCRIPT_DIR}"
fi
DATASETS_DIR="${PROJECT_ROOT}/datasets"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

log()  { printf '\n[STORM datasets] %s\n' "$*"; }
fail() { printf '\n[ERROR] %s\n' "$*" >&2; exit 1; }

command -v curl >/dev/null 2>&1 || fail "curl no está instalado."
command -v unzip >/dev/null 2>&1 || fail "unzip no está instalado."

download() {
    local url="$1"
    local output="$2"

    curl --fail --location --silent --show-error \
         --retry 3 --retry-delay 2 \
         --output "${output}" "${url}" ||
        fail "No se pudo descargar: ${url}"

    [[ -s "${output}" ]] || fail "El archivo descargado está vacío: ${output}"
}

mkdir -p \
    "${DATASETS_DIR}/auto-mpg" \
    "${DATASETS_DIR}/spotify-tracks" \
    "${DATASETS_DIR}/ag-news" \
    "${DATASETS_DIR}/digit-recognizer"

# ---------------------------------------------------------------------------
# Auto MPG
# CSV mirror of the classic UCI Auto MPG dataset.
# ---------------------------------------------------------------------------
log "Descargando Auto MPG..."
download \
    "https://huggingface.co/datasets/scikit-learn/auto-mpg/resolve/main/auto-mpg.csv" \
    "${TMP_DIR}/auto-mpg.csv"

mv -f "${TMP_DIR}/auto-mpg.csv" "${DATASETS_DIR}/auto-mpg/auto-mpg.csv"

# ---------------------------------------------------------------------------
# Spotify Tracks
# Public Hugging Face mirror of maharshipandya/spotify-tracks-dataset.
# ---------------------------------------------------------------------------
log "Descargando Spotify Tracks..."
download \
    "https://huggingface.co/datasets/maharshipandya/spotify-tracks-dataset/resolve/main/dataset.csv" \
    "${TMP_DIR}/spotify-tracks.csv"

mv -f "${TMP_DIR}/spotify-tracks.csv" "${DATASETS_DIR}/spotify-tracks/spotify-tracks.csv"

# ---------------------------------------------------------------------------
# AG News
# Downloads train and test JSONL splits from Hugging Face.
# ---------------------------------------------------------------------------
log "Descargando AG News..."
download \
    "https://huggingface.co/datasets/sh0416/ag_news/resolve/main/train.jsonl" \
    "${TMP_DIR}/ag-news-train.jsonl"

download \
    "https://huggingface.co/datasets/sh0416/ag_news/resolve/main/test.jsonl" \
    "${TMP_DIR}/ag-news-test.jsonl"

mv -f "${TMP_DIR}/ag-news-train.jsonl" "${DATASETS_DIR}/ag-news/ag-news-train.jsonl"
mv -f "${TMP_DIR}/ag-news-test.jsonl" "${DATASETS_DIR}/ag-news/ag-news-test.jsonl"

# ---------------------------------------------------------------------------
# Digit Recognizer
# Kaggle competition data. Requires Kaggle CLI + valid API token
# (~/.kaggle/access_token or KAGGLE_API_TOKEN) and competition access.
# It goes last so that a missing Kaggle setup does not block the public datasets.
# ---------------------------------------------------------------------------
log "Descargando Digit Recognizer desde Kaggle..."

if ! command -v kaggle >/dev/null 2>&1; then
    fail "No se encontró Kaggle CLI. Instálalo con: pip install kaggle. Consulta datasets/README.md para configurar las credenciales API."
fi

if [[ ! -s "${HOME}/.kaggle/access_token" ]] && \
   [[ -z "${KAGGLE_API_TOKEN:-}" ]]; then
    fail "No se encontraron credenciales de Kaggle. Configura ~/.kaggle/access_token o exporta KAGGLE_API_TOKEN."
fi

kaggle competitions download -c digit-recognizer -p "${TMP_DIR}" ||
    fail "No se pudo descargar 'digit-recognizer' desde Kaggle. Verifica tu token y haber aceptado las reglas de la competición."

# Unzip into a temporary directory and rename: Kaggle ships train.csv, test.csv and
# sample_submission.csv, but the project expects the dataset name as a prefix.
unzip -q -o "${TMP_DIR}/digit-recognizer.zip" -d "${TMP_DIR}/digit-recognizer"

for split in train test sample_submission; do
    src="${TMP_DIR}/digit-recognizer/${split}.csv"
    [[ -s "${src}" ]] || fail "Falta ${split}.csv en el zip de digit-recognizer."
    mv -f "${src}" "${DATASETS_DIR}/digit-recognizer/digit-recognizer-${split}.csv"
done

# ---------------------------------------------------------------------------
# Final check: every file must exist with the expected name.
# ---------------------------------------------------------------------------
EXPECTED=(
    "auto-mpg/auto-mpg.csv"
    "spotify-tracks/spotify-tracks.csv"
    "ag-news/ag-news-train.jsonl"
    "ag-news/ag-news-test.jsonl"
    "digit-recognizer/digit-recognizer-train.csv"
    "digit-recognizer/digit-recognizer-test.csv"
    "digit-recognizer/digit-recognizer-sample_submission.csv"
)
for f in "${EXPECTED[@]}"; do
    [[ -s "${DATASETS_DIR}/${f}" ]] || fail "Falta datasets/${f} tras la descarga."
done

log "Todos los datasets se descargaron correctamente en ${DATASETS_DIR}."