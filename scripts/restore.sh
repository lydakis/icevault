#!/usr/bin/env bash
# Restore files that IceVault backed up to S3 Glacier Deep Archive.
#
# Deep Archive objects can't be downloaded directly. A restore is a three-step process:
#   1. request   ask S3 to make temporary readable copies (Bulk: up to 48 hours, Standard: up to 12 hours)
#   2. status    check whether the copies are ready
#   3. download  copy the files to a local folder, then
#      verify    compare each file with the SHA-256 IceVault recorded at upload time
#
# Needs the AWS CLI v2 and credentials that allow s3:ListBucket, s3:GetObject and s3:RestoreObject.
# The IceVault backup key normally does NOT have s3:RestoreObject; use an admin login (--profile).
#
# Each backed-up folder lives under its own "<Mac name>/<folder name>/" path in the bucket (folders backed up by
# IceVault versions before that stay at the top level). IceVault Settings shows the path; so does
# "aws s3 ls s3://<bucket>/".
#
# Examples:
#   scripts/restore.sh request  --bucket my-backups --prefix "Sams-Mac/sam/Documents/Taxes" --profile admin
#   scripts/restore.sh status   --bucket my-backups --prefix "Sams-Mac/sam/Documents/Taxes" --profile admin
#   scripts/restore.sh download --bucket my-backups --prefix "Sams-Mac/sam/Documents/Taxes" --dest ~/Restored --profile admin
#   scripts/restore.sh verify   --bucket my-backups --prefix "Sams-Mac/sam/Documents/Taxes" --dest ~/Restored --profile admin
#
# See docs/RESTORE.md for the full guide, costs and how to restore an older version of a file.

set -euo pipefail

SHA256_METADATA_KEY="icevault-sha256"

usage() {
  cat <<'EOF'
Usage: scripts/restore.sh <request|status|download|verify> --bucket <name> [options]

Options:
  --bucket <name>     S3 bucket IceVault backs up to (required)
  --prefix <path>     Only files under this path in the bucket, e.g. "Sams-Mac/sam/Documents"
                      (default: everything in the bucket)
  --dest <dir>        Local folder to download into (download and verify)
  --tier <tier>       Bulk (default, cheapest, up to 48h) or Standard (up to 12h)
  --days <n>          Days the restored copies stay readable (default: 7)
  --parallel <n>      Requests to run at once (default: 8)
  --profile <name>    AWS CLI profile to use
  --region <region>   AWS region of the bucket
  -h, --help          Show this help
EOF
}

die() {
  echo "Error: $*" >&2
  exit 1
}

[[ $# -ge 1 ]] || { usage; exit 1; }
COMMAND="$1"
shift

BUCKET=""
PREFIX=""
DEST=""
TIER="Bulk"
DAYS="7"
PARALLEL="8"
AWS_ARGS=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --bucket) [[ $# -ge 2 ]] || die "--bucket needs a value"; BUCKET="$2"; shift 2 ;;
    --prefix) [[ $# -ge 2 ]] || die "--prefix needs a value"; PREFIX="$2"; shift 2 ;;
    --dest) [[ $# -ge 2 ]] || die "--dest needs a value"; DEST="$2"; shift 2 ;;
    --tier) [[ $# -ge 2 ]] || die "--tier needs a value"; TIER="$2"; shift 2 ;;
    --days) [[ $# -ge 2 ]] || die "--days needs a value"; DAYS="$2"; shift 2 ;;
    --parallel) [[ $# -ge 2 ]] || die "--parallel needs a value"; PARALLEL="$2"; shift 2 ;;
    --profile) [[ $# -ge 2 ]] || die "--profile needs a value"; AWS_ARGS+=(--profile "$2"); shift 2 ;;
    --region) [[ $# -ge 2 ]] || die "--region needs a value"; AWS_ARGS+=(--region "$2"); shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) die "Unknown option: $1" ;;
  esac
done

[[ -n "${BUCKET}" ]] || die "--bucket is required"
[[ "${TIER}" == "Bulk" || "${TIER}" == "Standard" ]] || die "--tier must be Bulk or Standard"
[[ "${DAYS}" =~ ^[0-9]+$ && "${DAYS}" -ge 1 ]] || die "--days must be a positive number"
[[ "${PARALLEL}" =~ ^[0-9]+$ && "${PARALLEL}" -ge 1 ]] || die "--parallel must be a positive number"
command -v aws >/dev/null 2>&1 || die "The AWS CLI is not installed. Install it with: brew install awscli"

# Strip leading and trailing slashes so "Documents/" and "/Documents" both work.
PREFIX="${PREFIX#/}"
PREFIX="${PREFIX%/}"
LIST_PREFIX="${PREFIX}"
if [[ -n "${LIST_PREFIX}" ]]; then
  LIST_PREFIX="${LIST_PREFIX}/"
fi

# Pass settings to the per-file workers started by xargs.
export BUCKET TIER DAYS DEST SHA256_METADATA_KEY
export AWS_ARGS_STRING="${AWS_ARGS[*]-}"

aws_cli() {
  # shellcheck disable=SC2086
  aws ${AWS_ARGS_STRING} "$@"
}
export -f aws_cli

OBJECTS_FILE=""
cleanup() {
  [[ -n "${OBJECTS_FILE}" ]] && rm -f "${OBJECTS_FILE}"
}
trap cleanup EXIT

# Lists "<key><TAB><storage class>" for every current object under the prefix into OBJECTS_FILE.
# Runs in the main shell so a failed or partial listing stops the script instead of
# letting request/verify report success for an incomplete set of files.
load_objects() {
  OBJECTS_FILE=$(mktemp)
  local listing
  if ! listing=$(aws_cli s3api list-objects-v2 \
    --bucket "${BUCKET}" \
    --prefix "${LIST_PREFIX}" \
    --query 'Contents[].[Key,StorageClass]' \
    --output text); then
    die "Listing s3://${BUCKET}/${LIST_PREFIX} failed; nothing was restored or verified."
  fi
  if [[ -n "${listing}" && "${listing}" != "None" ]]; then
    printf '%s\n' "${listing}" > "${OBJECTS_FILE}"
  fi

  # The CLI's text output doesn't escape tabs or newlines inside keys, so a file name containing
  # one would be split. Such lines don't have exactly two fields; refuse to guess at them.
  local unparseable
  unparseable=$(awk -F '\t' 'NF != 2' "${OBJECTS_FILE}" | wc -l | tr -d ' ')
  if [[ "${unparseable}" -gt 0 ]]; then
    UNPARSEABLE_KEYS="${unparseable}"
    awk -F '\t' 'NF == 2' "${OBJECTS_FILE}" > "${OBJECTS_FILE}.ok"
    mv "${OBJECTS_FILE}.ok" "${OBJECTS_FILE}"
    echo "Warning: ${unparseable} listing line(s) belong to file names containing a tab or line break." >&2
    echo "         Those files are skipped here; restore them by hand (see docs/RESTORE.md)." >&2
  fi
}
UNPARSEABLE_KEYS=0

# Prints archived keys (NUL-terminated) for xargs.
archived_keys() {
  awk -F '\t' '$2 == "DEEP_ARCHIVE" || $2 == "GLACIER" { print $1 }' "${OBJECTS_FILE}" | tr '\n' '\0'
}

all_keys() {
  awk -F '\t' '{ print $1 }' "${OBJECTS_FILE}" | tr '\n' '\0'
}

restore_one() {
  local key="$1" output
  [[ -n "${key}" ]] || return 0  # GNU xargs runs once even with no input
  if output=$(aws_cli s3api restore-object \
    --bucket "${BUCKET}" \
    --key "${key}" \
    --restore-request "{\"Days\":${DAYS},\"GlacierJobParameters\":{\"Tier\":\"${TIER}\"}}" 2>&1); then
    echo "REQUESTED	${key}"
  elif grep -q "RestoreAlreadyInProgress" <<<"${output}"; then
    echo "IN_PROGRESS	${key}"
  else
    echo "ERROR	${key}	$(tr '\n' ' ' <<<"${output}")"
  fi
}
export -f restore_one

status_one() {
  local key="$1" restore
  [[ -n "${key}" ]] || return 0  # GNU xargs runs once even with no input
  restore=$(aws_cli s3api head-object --bucket "${BUCKET}" --key "${key}" --query Restore --output text 2>&1) || {
    echo "ERROR	${key}	$(tr '\n' ' ' <<<"${restore}")"
    return 0
  }
  case "${restore}" in
    *'ongoing-request="false"'*) echo "READY	${key}" ;;
    *'ongoing-request="true"'*) echo "IN_PROGRESS	${key}" ;;
    *) echo "NOT_REQUESTED	${key}" ;;
  esac
}
export -f status_one

verify_one() {
  local key="$1" expected actual local_path
  [[ -n "${key}" ]] || return 0  # GNU xargs runs once even with no input
  local_path="${DEST}/${key}"
  if [[ ! -f "${local_path}" ]]; then
    echo "MISSING	${key}"
    return 0
  fi
  # A failed lookup (expired login, access denied, network) is an ERROR, not a missing hash.
  if ! expected=$(aws_cli s3api head-object --bucket "${BUCKET}" --key "${key}" \
    --query "Metadata.\"${SHA256_METADATA_KEY}\"" --output text 2>&1); then
    echo "ERROR	${key}	$(tr '\n' ' ' <<<"${expected}")"
    return 0
  fi
  if [[ -z "${expected}" || "${expected}" == "None" ]]; then
    echo "NO_HASH	${key}"
    return 0
  fi
  actual=$(shasum -a 256 < "${local_path}" | awk '{ print $1 }')
  if [[ "${actual}" == "${expected}" ]]; then
    echo "OK	${key}"
  else
    echo "MISMATCH	${key}"
  fi
}
export -f verify_one

# Runs a worker for every key and prints a summary of the result codes.
run_for_keys() {
  local worker="$1" results
  results=$(xargs -0 -n 1 -P "${PARALLEL}" bash -c "${worker} \"\$1\"" _)
  if [[ -z "${results}" ]]; then
    echo "No matching files found under s3://${BUCKET}/${LIST_PREFIX}"
    return 1
  fi
  echo "${results}" | awk -F '\t' '{ print $1 }' | sort | uniq -c | awk '{ printf "  %-14s %s\n", $2, $1 }'
  local problems
  problems=$(echo "${results}" | grep -E '^(ERROR|MISMATCH|MISSING)' || true)
  if [[ -n "${problems}" ]]; then
    echo
    echo "Problems (first 20):"
    echo "${problems}" | head -20
    return 2
  fi
}

case "${COMMAND}" in
  request|status|verify)
    load_objects
    ;;
esac

case "${COMMAND}" in
  request)
    echo "Requesting ${TIER} restore of archived files under s3://${BUCKET}/${LIST_PREFIX} for ${DAYS} days..."
    rc=0
    archived_keys | run_for_keys restore_one || rc=$?
    echo
    echo "Bulk restores finish within 48 hours, Standard within 12. Check progress with the status command."
    [[ "${UNPARSEABLE_KEYS}" -eq 0 || "${rc}" -ne 0 ]] || rc=2
    exit "${rc}"
    ;;
  status)
    archived_keys | run_for_keys status_one
    ;;
  download)
    [[ -n "${DEST}" ]] || die "--dest is required for download"
    mkdir -p "${DEST}"
    target="${DEST}"
    src="s3://${BUCKET}/"
    if [[ -n "${PREFIX}" ]]; then
      target="${DEST}/${PREFIX}"
      src="s3://${BUCKET}/${PREFIX}/"
    fi
    echo "Downloading ${src} to ${target}..."
    aws_cli s3 sync "${src}" "${target}" --force-glacier-transfer
    echo
    echo "Done. Now run the verify command to check every file against its recorded SHA-256."
    ;;
  verify)
    [[ -n "${DEST}" ]] || die "--dest is required for verify"
    echo "Verifying files in ${DEST} against the SHA-256 recorded at upload..."
    rc=0
    all_keys | run_for_keys verify_one || rc=$?
    echo
    echo "NO_HASH means IceVault had no hash for that file when it was uploaded; the file may still be fine."
    [[ "${UNPARSEABLE_KEYS}" -eq 0 || "${rc}" -ne 0 ]] || rc=2
    exit "${rc}"
    ;;
  -h|--help)
    usage
    ;;
  *)
    usage
    exit 1
    ;;
esac
