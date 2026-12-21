#!/usr/bin/env bash

# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Verifies an Apache Ozone release candidate: signatures, checksums, the src
# and bin tarballs, the src tarball against the RC tag, a build from the src
# tarball with an empty Maven repository, and runtime checks of the binary.
# It only reads: it needs no keys or accounts, and writes only to its work
# directory (temporary keyring, Maven repository, extracted tarballs).
#
# Run it from a git checkout of Ozone (master recommended), not from the RC's
# src tarball. See usage() for options.
#
# Checks that need Linux amd64 (build, runtime) run on the host if it is
# Linux amd64 with JDK 17+ and Maven, otherwise in the release image built
# from dev-support/release/Dockerfile, otherwise they are skipped.

CHECKS="signatures checksums src tag bin runtime build size"
KEYS_URL="https://dist.apache.org/repos/dist/release/ozone/KEYS"
GIT_URL="${VERIFY_RC_GIT_URL:-https://github.com/apache/ozone.git}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." >/dev/null 2>&1 && pwd)"

RESULT_CHECK=()
RESULT_STATUS=()
RESULT_MSG=()

usage() {
  cat <<USAGE
Usage: $(basename "$0") [options] <version> <rc>

Verifies the release candidate <version>-rc<rc>, for example: 2.3.0 0

Options:
  --source <url-or-dir>  where to get the artifacts from
                         (default: https://dist.apache.org/repos/dist/dev/ozone/<version>-rc<rc>/)
  --previous <version>   compare sizes with this released version
  --work-dir <dir>       reuse this directory (default: a new temporary one)
  --only <checks>        run only these checks (comma-separated)
  --skip <checks>        skip these checks (comma-separated)
  -h, --help             show this help

Checks: ${CHECKS// /,} (size only with --previous)

Exit codes: 0 no FAIL, 1 at least one FAIL, 2 execution error
(bad arguments, missing tool, download or network failure).
USAGE
}

die() {
  if [[ ${#RESULT_CHECK[@]} -gt 0 ]]; then
    print_summary
  fi
  echo "ERROR: $*" >&2
  exit 2
}

# Echoes a command, then runs it.
run_cmd() {
  printf '+' >&2
  printf ' %q' "$@" >&2
  printf '\n' >&2
  "$@"
}

require_tools() {
  local tool
  for tool in "$@"; do
    if ! command -v "${tool}" >/dev/null 2>&1; then
      die "required tool not found: ${tool}"
    fi
  done
}

default_source() {
  echo "https://dist.apache.org/repos/dist/dev/ozone/$1-rc$2/"
}

# Fails unless every name in the comma-separated list is a known check.
validate_checks() {
  local name
  for name in ${1//,/ }; do
    if [[ " ${CHECKS} " != *" ${name} "* ]]; then
      die "unknown check: ${name} (known: ${CHECKS// /,})"
    fi
  done
}

parse_args() {
  VERSION=""
  RC=""
  SOURCE=""
  PREVIOUS=""
  WORK_DIR=""
  ONLY=""
  SKIP=""
  local positional=()

  while [[ $# -gt 0 ]]; do
    case "$1" in
      --source|--previous|--work-dir|--only|--skip)
        if [[ $# -lt 2 ]]; then
          die "missing value for $1"
        fi
        case "$1" in
          --source) SOURCE="$2" ;;
          --previous) PREVIOUS="$2" ;;
          --work-dir) WORK_DIR="$2" ;;
          --only) ONLY="$2" ;;
          --skip) SKIP="$2" ;;
        esac
        shift 2
        ;;
      -h|--help)
        usage
        exit 0
        ;;
      -*)
        die "unknown option: $1"
        ;;
      *)
        positional+=("$1")
        shift
        ;;
    esac
  done

  if [[ ${#positional[@]} -ne 2 ]]; then
    usage >&2
    die "expected <version> <rc>"
  fi
  VERSION="${positional[0]}"
  RC="${positional[1]}"
  if [[ ! "${RC}" =~ ^[0-9]+$ ]]; then
    die "rc must be a number: ${RC}"
  fi

  validate_checks "${ONLY}"
  validate_checks "${SKIP}"

  if [[ -z "${SOURCE}" ]]; then
    SOURCE="$(default_source "${VERSION}" "${RC}")"
  elif [[ "${SOURCE}" == *://* ]] && [[ "${SOURCE}" != */ ]]; then
    SOURCE="${SOURCE}/"
  fi
}

check_enabled() {
  local name="$1"
  if [[ "${name}" == size ]] && [[ -z "${PREVIOUS}" ]]; then
    return 1
  fi
  if [[ -n "${ONLY}" ]] && [[ ",${ONLY}," != *",${name},"* ]]; then
    return 1
  fi
  if [[ ",${SKIP}," == *",${name},"* ]]; then
    return 1
  fi
  return 0
}

# Creates the work dir, or checks that an existing one was used for the same
# RC and source (RC0 and RC1 files have the same names).
init_work_dir() {
  if [[ -z "${WORK_DIR}" ]]; then
    WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/verify-rc.XXXXXX")"
  fi
  mkdir -p "${WORK_DIR}"
  local stamp="${WORK_DIR}/.verify-rc"
  local expected
  expected="$(printf 'version=%s\nrc=%s\nsource=%s\n' "${VERSION}" "${RC}" "${SOURCE}")"
  if [[ -f "${stamp}" ]]; then
    if [[ "$(cat "${stamp}")" != "${expected}" ]]; then
      die "work dir ${WORK_DIR} was used for another RC or source: $(tr '\n' ' ' < "${stamp}")"
    fi
  else
    echo "${expected}" > "${stamp}"
  fi
}

record() {
  RESULT_CHECK+=("$1")
  RESULT_STATUS+=("$2")
  RESULT_MSG+=("$3")
  echo "[$2] $1: $3" >&2
}

print_summary() {
  local i
  echo
  echo "Summary for Ozone ${VERSION:-?} RC${RC:-?}:"
  for ((i = 0; i < ${#RESULT_CHECK[@]}; i++)); do
    printf '%-12s %-8s %s\n' "${RESULT_CHECK[i]}" "${RESULT_STATUS[i]}" "${RESULT_MSG[i]}"
  done
}

exit_status() {
  local status
  for status in ${RESULT_STATUS[@]+"${RESULT_STATUS[@]}"}; do
    if [[ "${status}" == FAIL ]]; then
      echo 1
      return
    fi
  done
  echo 0
}

cleanup() {
  if [[ -n "${WORK_DIR:-}" ]] && [[ -d "${WORK_DIR}/gnupg" ]]; then
    gpgconf --homedir "${WORK_DIR}/gnupg" --kill gpg-agent >/dev/null 2>&1 || true
  fi
}

main() {
  parse_args "$@"
  require_tools curl gpg tar git perl
  init_work_dir
  trap cleanup EXIT
  echo "Verifying Ozone ${VERSION} RC${RC} from ${SOURCE}" >&2
  echo "Work dir: ${WORK_DIR}" >&2

  local check
  for check in ${CHECKS}; do
    if check_enabled "${check}"; then
      "check_${check}"
    fi
  done

  print_summary
  echo "Work dir: ${WORK_DIR}"
  exit "$(exit_status)"
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  set -euo pipefail
  main "$@"
fi
