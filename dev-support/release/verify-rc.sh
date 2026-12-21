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
IMAGE="${OZONE_RELEASE_IMAGE:-ozone-release-build}"
PREVIOUS_URL="${VERIFY_RC_PREVIOUS_URL:-https://archive.apache.org/dist/ozone/}"
GLIBC_MAX=2.34
GLIBCXX_MAX=3.4.29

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
  FINISHED=1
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
  WORK_DIR="$(cd "${WORK_DIR}" && pwd)"
  local stamp="${WORK_DIR}/.verify-rc"
  local expected
  expected="$(printf 'version=%s\nrc=%s\nsource=%s\ngit=%s\n' "${VERSION}" "${RC}" "${SOURCE}" "${GIT_URL}")"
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

artifact_names() {
  echo "ozone-$1-src.tar.gz"
  echo "ozone-$1.tar.gz"
}

# Copies or downloads one file of the RC into DL_DIR, unless already there.
# Returns 1 if the source does not have the file.
fetch_file() {
  local name="$1"
  local base="${2:-${SOURCE}}"
  local dest="${3:-${DL_DIR}}/${name}"
  if [[ -f "${dest}" ]]; then
    return 0
  fi
  if [[ "${base}" == *://* ]]; then
    local code
    if ! code="$(run_cmd curl -sS -L -o "${dest}.part" -w '%{http_code}' "${base}${name}")"; then
      rm -f "${dest}.part"
      die "download failed: ${base}${name}"
    fi
    if [[ "${code}" == 404 ]]; then
      rm -f "${dest}.part"
      return 1
    fi
    if [[ "${code}" != 200 ]]; then
      rm -f "${dest}.part"
      die "download failed with HTTP ${code}: ${base}${name}"
    fi
  else
    if [[ ! -f "${base}/${name}" ]]; then
      return 1
    fi
    run_cmd cp "${base}/${name}" "${dest}.part"
  fi
  mv "${dest}.part" "${dest}"
}

# Gets both tarballs with their .asc, .sha512 and .mds into DL_DIR, once.
ensure_artifacts() {
  if [[ -n "${ARTIFACTS_FETCHED:-}" ]]; then
    return 0
  fi
  ARTIFACTS_FETCHED=1
  DL_DIR="${WORK_DIR}/dl"
  mkdir -p "${DL_DIR}"

  local name ext missing=0
  for name in $(artifact_names "${VERSION}"); do
    for ext in "" .asc .sha512 .mds; do
      if fetch_file "${name}${ext}"; then
        continue
      fi
      if [[ "${ext}" == .mds ]]; then
        record files INFO "no ${name}.mds"
      else
        record files FAIL "missing ${name}${ext}"
        missing=1
      fi
    done
  done
  if [[ ${missing} -eq 0 ]]; then
    record files PASS "tarballs, .asc and .sha512 present"
  fi
}

# Extracts a tarball into <dest>, via <dest>.tmp so that a failed or
# interrupted extraction is never reused. bsdtar (macOS) hides AppleDouble
# ._* entries unless told otherwise.
extract() {
  local tarball="$1"
  local dest="$2"
  if [[ -d "${dest}" ]]; then
    return 0
  fi
  rm -rf "${dest}.tmp"
  mkdir -p "${dest}.tmp"
  local opts=()
  if [[ "$(tar --version 2>&1)" == *bsdtar* ]]; then
    opts=(--options '!mac-ext')
  fi
  if ! run_cmd tar ${opts[@]+"${opts[@]}"} -xzf "${tarball}" -C "${dest}.tmp"; then
    rm -rf "${dest}.tmp"
    return 1
  fi
  # Entries without read permission would make find and cmp fail.
  chmod -R u+rwX "${dest}.tmp"
  mv "${dest}.tmp" "${dest}"
}

sha512_hex() {
  local out
  if command -v shasum >/dev/null 2>&1; then
    out="$(run_cmd shasum -a 512 "$1")"
  else
    out="$(run_cmd sha512sum "$1")"
  fi
  echo "${out%% *}" | tr '[:upper:]' '[:lower:]'
}

# Prints the SHA512 from a "gpg --print-mds" file: the value may span several
# lines, continuation lines start with spaces.
mds_sha512() {
  awk '
    / SHA512 = / { found = 1; sub(/.* SHA512 = /, ""); print; next }
    found && /^[^ ]/ { found = 0 }
    found { print }
  ' "$1" | tr -d ' \t\n' | tr '[:upper:]' '[:lower:]'
}

# Accepts gpg --status-fd output only for exactly one good, valid signature
# over external data: no embedded plaintext, no bad, expired or revoked one.
signature_status_ok() {
  local status="$1"
  local line count_new=0 count_good=0 count_valid=0
  while IFS= read -r line; do
    case "${line}" in
      "[GNUPG:] NEWSIG"*) count_new=$((count_new + 1)) ;;
      "[GNUPG:] GOODSIG "*) count_good=$((count_good + 1)) ;;
      "[GNUPG:] VALIDSIG "*) count_valid=$((count_valid + 1)) ;;
      "[GNUPG:] PLAINTEXT"*|"[GNUPG:] BADSIG "*|"[GNUPG:] ERRSIG "*|"[GNUPG:] EXPSIG "*|"[GNUPG:] EXPKEYSIG "*|"[GNUPG:] REVKEYSIG "*)
        return 1
        ;;
    esac
  done <<< "${status}"
  [[ ${count_new} -le 1 ]] && [[ ${count_good} -eq 1 ]] && [[ ${count_valid} -eq 1 ]]
}

# A detached ASCII-armored signature, not a signed message that carries its
# own data (gpg would verify that data and ignore the tarball).
is_detached_signature() {
  local first
  first="$(head -n 1 "$1" | tr -d '\r')"
  [[ "${first}" == "-----BEGIN PGP SIGNATURE-----" ]]
}

check_signatures() {
  ensure_artifacts
  local gnupg="${WORK_DIR}/gnupg"
  local keys="${WORK_DIR}/KEYS"
  mkdir -p "${gnupg}"
  chmod 700 "${gnupg}"
  if [[ ! -s "${keys}" ]]; then
    if ! run_cmd curl -fsSL -o "${keys}.part" "${KEYS_URL}"; then
      rm -f "${keys}.part"
      die "cannot download ${KEYS_URL}"
    fi
    mv "${keys}.part" "${keys}"
  fi
  # Some old keys in KEYS may fail to import, that is not an error here.
  run_cmd gpg --homedir "${gnupg}" --batch --quiet --import "${keys}" 2>/dev/null || true

  local name file asc status fpr pk_algo info len uid
  for name in $(artifact_names "${VERSION}"); do
    file="${DL_DIR}/${name}"
    asc="${file}.asc"
    if [[ ! -f "${file}" ]] || [[ ! -f "${asc}" ]]; then
      record signatures FAIL "cannot verify ${name}: tarball or .asc missing"
      continue
    fi
    if ! is_detached_signature "${asc}"; then
      record signatures FAIL "${name}.asc is not a detached ASCII-armored signature"
      continue
    fi
    status="$(run_cmd gpg --homedir "${gnupg}" --batch --status-fd 1 --verify "${asc}" "${file}" 2>/dev/null)" || true
    if ! signature_status_ok "${status}"; then
      record signatures FAIL "bad, unknown, expired or revoked signature: ${name}"
      continue
    fi
    fpr="$(echo "${status}" | awk '$2 == "VALIDSIG" { print $3 }')"
    pk_algo="$(echo "${status}" | awk '$2 == "VALIDSIG" { print $9 }')"
    info="$(gpg --homedir "${gnupg}" --batch --with-colons --list-keys "${fpr}" 2>/dev/null | awk -F: -v fpr="${fpr}" '
      $1 == "pub" || $1 == "sub" { len = $3 }
      $1 == "fpr" && $10 == fpr { key_len = len }
      $1 == "uid" && uid == "" { uid = $10 }
      END { print key_len ":" uid }')" || true
    len="${info%%:*}"
    uid="${info#*:}"
    if [[ "${pk_algo}" == 1 ]]; then
      record signatures PASS "${name}: signed by ${uid} (${fpr}, RSA ${len} bits)"
      if [[ -z "${len}" ]] || [[ "${len}" -lt 4096 ]]; then
        record signatures WARNING "${name}: RSA key shorter than 4096 bits (${len:-unknown})"
      fi
    else
      record signatures PASS "${name}: signed by ${uid} (${fpr}, algorithm ${pk_algo}, ${len} bits)"
    fi
  done
}

check_checksums() {
  ensure_artifacts
  local name file sum_file actual expected listed rest mds
  for name in $(artifact_names "${VERSION}"); do
    file="${DL_DIR}/${name}"
    sum_file="${file}.sha512"
    if [[ ! -f "${file}" ]] || [[ ! -f "${sum_file}" ]]; then
      record checksums FAIL "cannot check ${name}: tarball or .sha512 missing"
      continue
    fi
    actual="$(sha512_hex "${file}")"
    read -r expected listed rest < "${sum_file}" || true
    expected="$(echo "${expected}" | tr '[:upper:]' '[:lower:]')"
    listed="${listed#\*}"
    listed="${listed##*/}"
    if [[ "${expected}" != "${actual}" ]]; then
      record checksums FAIL "${name}: SHA512 does not match ${name}.sha512"
    elif [[ "${listed}" != "${name}" ]]; then
      record checksums FAIL "${name}.sha512 is for ${listed:-no file name}, not ${name}"
    elif [[ -f "${file}.mds" ]]; then
      mds="$(mds_sha512 "${file}.mds")"
      if [[ "${mds}" != "${actual}" ]]; then
        record checksums FAIL "${name}: SHA512 in ${name}.mds does not match"
      else
        record checksums PASS "${name}: .sha512 and .mds match"
      fi
    else
      record checksums PASS "${name}: .sha512 matches"
    fi
  done
}

# Prints the first lines of a list file on one line, with the total count.
short_list() {
  local count
  count="$(wc -l < "$1" | tr -d ' ')"
  if [[ "${count}" -gt 10 ]]; then
    echo "$(head -n 10 "$1" | tr '\n' ' ')(+$((count - 10)) more, see $1)"
  else
    tr '\n' ' ' < "$1" | sed 's/ $//'
  fi
}

# Records FAIL for anything next to the expected top-level directory of an
# extracted tarball: only that directory is checked.
check_top_level() {
  local dir="$1"
  local expected="$2"
  local check="$3"
  local extra="" entry
  while IFS= read -r -d '' entry; do
    extra+="$(printf '%q ' "${entry##*/}")"
  done < <(find "${dir}" -mindepth 1 -maxdepth 1 ! -name "${expected}" -print0)
  if [[ -n "${extra}" ]]; then
    record "${check}" FAIL "unexpected top-level entries besides ${expected}: ${extra}"
  fi
}

# Extracts the src tarball once. Returns 1 (and records FAIL once) if that
# is not possible.
ensure_src() {
  if [[ -n "${SRC_STATE:-}" ]]; then
    [[ "${SRC_STATE}" == ok ]]
    return
  fi
  SRC_STATE=failed
  ensure_artifacts
  local tarball="${DL_DIR}/ozone-${VERSION}-src.tar.gz"
  SRC_DIR="${WORK_DIR}/src/ozone-${VERSION}-src"
  if [[ ! -f "${tarball}" ]]; then
    record src FAIL "no src tarball"
    return 1
  fi
  if ! extract "${tarball}" "${WORK_DIR}/src"; then
    record src FAIL "cannot extract ${tarball}"
    return 1
  fi
  check_top_level "${WORK_DIR}/src" "ozone-${VERSION}-src" src
  if [[ ! -d "${SRC_DIR}" ]]; then
    record src FAIL "src tarball has no top-level ozone-${VERSION}-src directory"
    return 1
  fi
  SRC_STATE=ok
}

# Returns 0 if the tag exists at GIT_URL, 1 if not; exits 2 on other errors.
remote_tag_exists() {
  local rc=0
  run_cmd git ls-remote --exit-code "${GIT_URL}" "refs/tags/$1" >/dev/null || rc=$?
  case "${rc}" in
    0) return 0 ;;
    2) return 1 ;;
    *) die "cannot query ${GIT_URL} (git ls-remote exit code ${rc})" ;;
  esac
}

fetch_remote_tag() {
  TAG_GIT_DIR="${WORK_DIR}/git"
  if [[ ! -d "${TAG_GIT_DIR}" ]]; then
    run_cmd git init -q --bare "${TAG_GIT_DIR}"
  fi
  if ! run_cmd git -C "${TAG_GIT_DIR}" fetch -q --depth 1 "${GIT_URL}" "refs/tags/$1"; then
    die "cannot fetch tag $1 from ${GIT_URL}"
  fi
  TAG_NAME="$1"
  TAG_COMMIT="$(git -C "${TAG_GIT_DIR}" rev-parse 'FETCH_HEAD^{commit}')"
}

# Finds the tag to compare with: the RC tag at apache, the RC tag in this
# checkout (not pushed yet), or the release tag at apache. Extracts its tree.
# Returns 1 if there is none.
ensure_tag() {
  if [[ -n "${TAG_STATE:-}" ]]; then
    [[ "${TAG_STATE}" == ok ]]
    return
  fi
  TAG_STATE=none
  TAG_NAME=""
  TAG_COMMIT=""
  TAG_NOTE=""
  local rc_tag="ozone-${VERSION}-RC${RC}"
  local release_tag="ozone-${VERSION}"
  if remote_tag_exists "${rc_tag}"; then
    fetch_remote_tag "${rc_tag}"
    TAG_NOTE="RC tag at ${GIT_URL}"
  elif TAG_COMMIT="$(git -C "${REPO_ROOT}" rev-parse -q --verify "refs/tags/${rc_tag}^{commit}" 2>/dev/null)"; then
    TAG_NAME="${rc_tag}"
    TAG_GIT_DIR="${REPO_ROOT}"
    TAG_NOTE="local tag, not pushed yet"
  elif remote_tag_exists "${release_tag}"; then
    fetch_remote_tag "${release_tag}"
    TAG_NOTE="release tag at ${GIT_URL}"
  else
    return 1
  fi
  # Keyed by commit, so a tree extracted for another commit is never reused.
  TAG_DIR="${WORK_DIR}/tag-${TAG_COMMIT}"
  if [[ ! -d "${TAG_DIR}" ]]; then
    rm -rf "${TAG_DIR}.tmp"
    mkdir -p "${TAG_DIR}.tmp"
    if ! git -C "${TAG_GIT_DIR}" archive "${TAG_COMMIT}" | tar -x -C "${TAG_DIR}.tmp"; then
      die "cannot extract ${TAG_NAME}"
    fi
    mv "${TAG_DIR}.tmp" "${TAG_DIR}"
  fi
  echo "Tag: ${TAG_NAME} (${TAG_NOTE}), commit ${TAG_COMMIT}" >&2
  TAG_STATE=ok
}

# Lists non-empty binary files under a directory, relative and sorted.
# (BSD grep -IL skips binary files instead of listing them, so use perl.)
list_binary_files() {
  (cd "$1" && find . -type f -size +0 -print0 \
    | xargs -0 perl -e 'for (@ARGV) { print "$_\n" if -B $_ }' \
    | sed 's|^\./||' | LC_ALL=C sort)
}

# Compares two files; symlinks by their target, never following them.
same_entry() {
  if [[ -L "$1" ]] || [[ -L "$2" ]]; then
    [[ -L "$1" ]] && [[ -L "$2" ]] && [[ "$(readlink "$1")" == "$(readlink "$2")" ]]
  else
    cmp -s "$1" "$2"
  fi
}

# How to treat a file that is in the src tarball but not in the tag.
classify_tarball_only() {
  case "$1" in
    licenses/LICENSE-*.txt) echo LICENSE ;;
    dependency-reduced-pom.xml|*/dependency-reduced-pom.xml) echo INFO ;;
    *) echo FAIL ;;
  esac
}

check_src() {
  ensure_src || return 0
  local out="${WORK_DIR}/check-src"
  local failed=0
  mkdir -p "${out}"

  (cd "${SRC_DIR}" && find . -name pom.xml.versionsBackup | sed 's|^\./||') > "${out}/versions-backup.txt"
  (cd "${WORK_DIR}/src" && find . -name '._*' | sed 's|^\./||') > "${out}/apple-double.txt"
  (cd "${SRC_DIR}" && grep -rl --include=pom.xml -e '-SNAPSHOT' . | sed 's|^\./||') > "${out}/snapshot-poms.txt" || true
  if [[ -s "${out}/versions-backup.txt" ]]; then
    record src FAIL "pom.xml.versionsBackup files: $(short_list "${out}/versions-backup.txt")"
    failed=1
  fi
  if [[ -s "${out}/apple-double.txt" ]]; then
    record src FAIL "AppleDouble ._* files: $(short_list "${out}/apple-double.txt")"
    failed=1
  fi
  if [[ -s "${out}/snapshot-poms.txt" ]]; then
    record src FAIL "pom.xml with -SNAPSHOT: $(short_list "${out}/snapshot-poms.txt")"
    failed=1
  fi
  local missing="" f
  for f in LICENSE.txt NOTICE.txt pom.xml; do
    if [[ ! -f "${SRC_DIR}/${f}" ]]; then
      missing+="${f} "
    fi
  done
  if [[ -n "${missing}" ]]; then
    record src FAIL "missing: ${missing% }"
    failed=1
  fi

  # Binary files are allowed only if they are in the git tag too.
  list_binary_files "${SRC_DIR}" > "${out}/binary.txt"
  if [[ -s "${out}/binary.txt" ]]; then
    if ensure_tag; then
      local f
      : > "${out}/binary-not-in-tag.txt"
      while IFS= read -r f; do
        if [[ ! -e "${TAG_DIR}/${f}" ]]; then
          echo "${f}" >> "${out}/binary-not-in-tag.txt"
        fi
      done < "${out}/binary.txt"
      if [[ -s "${out}/binary-not-in-tag.txt" ]]; then
        record src FAIL "binary files not in ${TAG_NAME}: $(short_list "${out}/binary-not-in-tag.txt")"
        failed=1
      fi
    else
      record src INFO "binary files (no tag to compare): $(short_list "${out}/binary.txt")"
    fi
  fi

  if [[ ${failed} -eq 0 ]]; then
    record src PASS "no versionsBackup, ._*, SNAPSHOT poms or unexpected binary files ($(wc -l < "${out}/binary.txt" | tr -d ' ') binary files checked)"
  fi
}

check_tag() {
  ensure_src || return 0
  if ! ensure_tag; then
    record tag SKIPPED "no tag ozone-${VERSION}-RC${RC} or ozone-${VERSION} at ${GIT_URL} or in ${REPO_ROOT}"
    return 0
  fi
  local out="${WORK_DIR}/check-tag"
  local licenses="hadoop-ozone/dist/src/main/license/src/licenses"
  local failed=0 f
  mkdir -p "${out}"
  (cd "${SRC_DIR}" && find . \( -type f -o -type l \) | sed 's|^\./||' | LC_ALL=C sort) > "${out}/src-files.txt"
  (cd "${TAG_DIR}" && find . \( -type f -o -type l \) | sed 's|^\./||' | LC_ALL=C sort) > "${out}/tag-files.txt"
  LC_ALL=C comm -12 "${out}/src-files.txt" "${out}/tag-files.txt" > "${out}/both.txt"
  LC_ALL=C comm -23 "${out}/src-files.txt" "${out}/tag-files.txt" > "${out}/only-src.txt"
  LC_ALL=C comm -13 "${out}/src-files.txt" "${out}/tag-files.txt" > "${out}/only-tag.txt"
  if [[ ! -s "${out}/both.txt" ]]; then
    record tag FAIL "no file in common with ${TAG_NAME}"
    failed=1
  fi
  : > "${out}/differ.txt"
  : > "${out}/unexpected.txt"
  : > "${out}/generated.txt"

  echo "+ cmp each of $(wc -l < "${out}/both.txt" | tr -d ' ') files in both" >&2
  while IFS= read -r f; do
    if ! same_entry "${SRC_DIR}/${f}" "${TAG_DIR}/${f}"; then
      echo "${f}" >> "${out}/differ.txt"
    fi
  done < "${out}/both.txt"

  while IFS= read -r f; do
    case "$(classify_tarball_only "${f}")" in
      LICENSE)
        if ! same_entry "${SRC_DIR}/${f}" "${TAG_DIR}/${licenses}/${f#licenses/}"; then
          echo "${f}" >> "${out}/differ.txt"
        fi
        ;;
      INFO) echo "${f}" >> "${out}/generated.txt" ;;
      *) echo "${f}" >> "${out}/unexpected.txt" ;;
    esac
  done < "${out}/only-src.txt"

  if [[ -s "${out}/differ.txt" ]]; then
    record tag FAIL "files differ from ${TAG_NAME}: $(short_list "${out}/differ.txt")"
    failed=1
  fi
  if [[ -s "${out}/unexpected.txt" ]]; then
    record tag FAIL "files only in the src tarball: $(short_list "${out}/unexpected.txt")"
    failed=1
  fi
  if [[ -s "${out}/generated.txt" ]]; then
    record tag INFO "generated files only in the src tarball: $(short_list "${out}/generated.txt")"
  fi
  if [[ -s "${out}/only-tag.txt" ]]; then
    record tag INFO "$(wc -l < "${out}/only-tag.txt" | tr -d ' ') files only in the tag (not packaged): $(short_list "${out}/only-tag.txt")"
  fi
  if [[ ${failed} -eq 0 ]]; then
    record tag PASS "src tarball matches ${TAG_NAME} (${TAG_NOTE}, ${TAG_COMMIT})"
  fi
}

# Extracts the bin tarball once. Returns 1 (and records FAIL once) if that
# is not possible.
ensure_bin() {
  if [[ -n "${BIN_STATE:-}" ]]; then
    [[ "${BIN_STATE}" == ok ]]
    return
  fi
  BIN_STATE=failed
  ensure_artifacts
  local tarball="${DL_DIR}/ozone-${VERSION}.tar.gz"
  BIN_DIR="${WORK_DIR}/bin/ozone-${VERSION}"
  if [[ ! -f "${tarball}" ]]; then
    record bin FAIL "no bin tarball"
    return 1
  fi
  if ! extract "${tarball}" "${WORK_DIR}/bin"; then
    record bin FAIL "cannot extract ${tarball}"
    return 1
  fi
  check_top_level "${WORK_DIR}/bin" "ozone-${VERSION}" bin
  if [[ ! -d "${BIN_DIR}" ]]; then
    record bin FAIL "bin tarball has no top-level ozone-${VERSION} directory"
    return 1
  fi
  BIN_STATE=ok
}

# Lists the jars of a distribution without versions, the same way as
# hadoop-ozone/dist/src/main/license/update-jar-report.sh.
jar_report() {
  (cd "$1" && find . -type f -name "*.jar" | cut -c3- \
    | perl -wpl -e 's/-[0-9]+(\.[0-9]+)*(-([0-9a-z]+-)?SNAPSHOT)?+//g; s/\.v\d+\.jar/.jar/g;' \
    | { grep -v -e jacoco -e hdds-test-utils || true; } | sort)
}

check_bin() {
  ensure_bin || return 0
  local out="${WORK_DIR}/check-bin"
  local lib="${BIN_DIR}/share/ozone/lib"
  local failed=0 count
  mkdir -p "${out}"

  (cd "${WORK_DIR}/bin" && find . -name '*-SNAPSHOT*' | sed 's|^\./||') > "${out}/snapshot.txt"
  (cd "${WORK_DIR}/bin" && find . -name '._*' | sed 's|^\./||') > "${out}/apple-double.txt"
  if [[ -s "${out}/snapshot.txt" ]]; then
    record bin FAIL "SNAPSHOT files: $(short_list "${out}/snapshot.txt")"
    failed=1
  fi
  if [[ -s "${out}/apple-double.txt" ]]; then
    record bin FAIL "AppleDouble ._* files: $(short_list "${out}/apple-double.txt")"
    failed=1
  fi

  if [[ -d "${lib}" ]]; then
    (cd "${lib}" && find . -maxdepth 1 -type f \( -name 'hdds-*.jar' -o -name 'ozone-*.jar' \) | sed 's|^\./||' | LC_ALL=C sort) > "${out}/ozone-jars.txt"
  else
    : > "${out}/ozone-jars.txt"
  fi
  count="$(wc -l < "${out}/ozone-jars.txt" | tr -d ' ')"
  if [[ "${count}" -eq 0 ]]; then
    record bin FAIL "no hdds-* or ozone-* jars in share/ozone/lib"
    failed=1
  else
    { grep -v -e "-${VERSION}\.jar\$" "${out}/ozone-jars.txt" || true; } > "${out}/wrong-version.txt"
    if [[ -s "${out}/wrong-version.txt" ]]; then
      record bin FAIL "Ozone jars not at version ${VERSION}: $(short_list "${out}/wrong-version.txt")"
      failed=1
    fi
  fi

  if ensure_src; then
    if ! diff -uw <(sort -u "${SRC_DIR}/hadoop-ozone/dist/src/main/license/jar-report.txt") \
        <(jar_report "${BIN_DIR}" | sort -u) > "${out}/jar-report.diff"; then
      record bin FAIL "jar-report.txt does not match the jars in the tarball, see ${out}/jar-report.diff"
      failed=1
    fi
  else
    record bin FAIL "jar-report.txt not compared: src tarball not available"
    failed=1
  fi

  if [[ ${failed} -eq 0 ]]; then
    record bin PASS "no SNAPSHOT or ._* files, ${count} Ozone jars at ${VERSION}, jar-report.txt matches"
  fi
}

# Status 0 if version $1 <= $2, 1 if not, 2 if either is empty.
version_le() {
  if [[ -z "$1" ]] || [[ -z "$2" ]]; then
    return 2
  fi
  [[ "$(printf '%s\n%s\n' "$1" "$2" | sort -V | head -n 1)" == "$1" ]]
}

java_17_or_newer() {
  local line major
  line="$(java -version 2>&1 | head -n 1)" || return 1
  major="$(echo "${line}" | sed -E 's/.*version "([0-9]+).*/\1/')"
  [[ "${major}" =~ ^[0-9]+$ ]] && [[ "${major}" -ge 17 ]]
}

# Where Linux amd64 checks run: host, docker or none.
linux_runner() {
  if [[ -n "${VERIFY_RC_RUNNER:-}" ]]; then
    echo "${VERIFY_RC_RUNNER}"
  elif [[ "$(uname -s)" == Linux ]] && [[ "$(uname -m)" == x86_64 ]] && java_17_or_newer \
      && command -v mvn >/dev/null 2>&1 && command -v objdump >/dev/null 2>&1 && command -v unzip >/dev/null 2>&1; then
    echo host
  elif command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
    echo docker
  else
    echo none
  fi
}

# Builds the release image from this checkout, once per run (same arguments
# as run-in-docker.sh).
ensure_image() {
  if [[ -n "${IMAGE_READY:-}" ]]; then
    return 0
  fi
  local log="${WORK_DIR}/docker-build.log"
  echo "Building image ${IMAGE} (the first build takes a while)" >&2
  if ! run_cmd docker build --load --platform linux/amd64 \
      --build-arg "USER_ID=$(id -u)" --build-arg "GROUP_ID=$(id -g)" \
      -t "${IMAGE}" "${REPO_ROOT}/dev-support/release" > "${log}" 2>&1; then
    tail -n 20 "${log}" >&2
    die "cannot build image ${IMAGE}, see ${log}"
  fi
  IMAGE_READY=1
}

# Runs a bash script on Linux amd64: on the host, or in the release image.
# The script sees $REL (read-only input dir, may be empty) and $WORK
# (writable dir) as environment variables.
run_linux() {
  local ro="$1"
  local rw="$2"
  local script="$3"
  if [[ "$(linux_runner)" == host ]]; then
    # Ozone's launcher scripts break on paths with spaces, so give the
    # script symlinks without them. (Maven still sees the real path.)
    local rc=0
    LINKS_DIR="$(mktemp -d /tmp/verify-rc-links.XXXXXX)" || return 1
    ln -s "${rw}" "${LINKS_DIR}/work" || return 1
    if [[ -n "${ro}" ]]; then
      ln -s "${ro}" "${LINKS_DIR}/rel" || return 1
    fi
    REL="${ro:+${LINKS_DIR}/rel}" WORK="${LINKS_DIR}/work" run_cmd bash -c "${script}" || rc=$?
    rm -rf "${LINKS_DIR}"
    LINKS_DIR=""
    return "${rc}"
  else
    ensure_image
    local args=(--rm --platform linux/amd64 -v "${rw}:/work" -e WORK=/work -w /work)
    if [[ -n "${ro}" ]]; then
      args+=(-v "${ro}:/rel:ro" -e REL=/rel)
    fi
    run_cmd docker run "${args[@]}" "${IMAGE}" bash -c "${script}"
  fi
}

# Prints "version|release name|commit" from "ozone version" output.
parse_ozone_version() {
  local line version release commit
  line="$(grep -E '^[0-9][0-9A-Za-z.-]*\(.*\)$' "$1" | head -n 1)" || true
  version="${line%%(*}"
  release="${line#*(}"
  release="${release%)}"
  commit="$(grep -oE -e '-r [0-9a-f]{40}' "$1" | head -n 1 | cut -c4-)" || true
  echo "${version}|${release}|${commit}"
}

# Prints "Ratis version|source repository" from "ozone version" output.
parse_ratis_and_repo() {
  local ratis repo
  ratis="$(sed -n 's/^With Apache Ratis: \([^ ]*\).*/\1/p' "$1" | head -n 1)"
  repo="$(sed -n 's/^Source code repository \([^ ]*\) .*/\1/p' "$1" | head -n 1)"
  echo "${ratis}|${repo}"
}

# The release guide asks for a released Ratis and a build from apache/ozone.
check_version_details() {
  local ratis repo lower
  IFS='|' read -r ratis repo <<< "$1"
  if [[ -z "${ratis}" ]] || [[ "${ratis}" == *SNAPSHOT* ]]; then
    record runtime FAIL "ozone version reports Ratis ${ratis:-unknown}, expected a released version"
  else
    record runtime PASS "ozone version: Ratis ${ratis}"
  fi
  lower="$(echo "${repo}" | tr '[:upper:]' '[:lower:]')"
  if [[ "${repo}" == Unknown ]] || [[ -z "${repo}" ]]; then
    record runtime WARNING "ozone version reports source repository ${repo:-missing}"
  elif [[ "${lower}" =~ ^(https?://([^/@]+@)?|ssh://git@|git@)github\.com[:/]apache/ozone(\.git)?/?$ ]] \
      || [[ "${lower}" =~ ^https://gitbox\.apache\.org/repos/asf/ozone(\.git)?/?$ ]]; then
    record runtime PASS "ozone version: repository ${repo}"
  else
    record runtime FAIL "ozone version: repository ${repo} is not apache/ozone"
  fi
}

# Prints true/false for one library in "ozone debug checknative" output.
native_value() {
  awk -F: -v name="$2" '{ key = $1; gsub(/ /, "", key) } key == name { split($2, v, " "); print v[1]; exit }' "$1"
}

# Status 0 if signatures or checksums recorded a FAIL: the tarballs may not
# be what the release manager built, so their code should not be run.
rc_unverified() {
  local i
  for ((i = 0; i < ${#RESULT_CHECK[@]}; i++)); do
    if [[ "${RESULT_STATUS[i]}" == FAIL ]] && [[ "${RESULT_CHECK[i]}" == signatures || "${RESULT_CHECK[i]}" == checksums ]]; then
      return 0
    fi
  done
  return 1
}

check_runtime() {
  if [[ "$(linux_runner)" == none ]]; then
    record runtime SKIPPED "needs Linux amd64 (with JDK 17+ and Maven) or Docker"
    return 0
  fi
  if rc_unverified; then
    record runtime SKIPPED "signatures or checksums failed, not running code from the RC"
    return 0
  fi
  ensure_bin || return 0
  ensure_tag || true
  local out="${WORK_DIR}/check-runtime"
  rm -rf "${out}"
  mkdir -p "${out}"
  run_linux "${BIN_DIR}" "${out}" '
    export OZONE_HOME="$REL" OZONE_LOG_DIR="$WORK/logs"
    "$REL/bin/ozone" version > "$WORK/version.txt" 2>&1
    echo "$?" > "$WORK/version.rc"
    "$REL/bin/ozone" debug checknative > "$WORK/checknative.txt" 2>&1
    mkdir -p "$WORK/so"
    unzip -o -q "$REL/share/ozone/lib/hdds-rocks-native-'"${VERSION}"'.jar" libozone_rocksdb_tools.so -d "$WORK/so"
    for f in "$WORK"/so/*.so "$REL"/lib/native/*.so*; do
      if [ ! -f "$f" ] || [ -L "$f" ]; then
        continue
      fi
      if syms="$(objdump -T "$f" 2>/dev/null)"; then
        g="$(printf "%s\n" "$syms" | grep -oE "GLIBC_[0-9.]+" | sed "s/GLIBC_//" | sort -uV | tail -n 1)"
        gx="$(printf "%s\n" "$syms" | grep -oE "GLIBCXX_[0-9.]+" | sed "s/GLIBCXX_//" | sort -uV | tail -n 1)"
        echo "$(basename "$f") readable ${g:-none} ${gx:-none}"
      else
        echo "$(basename "$f") unreadable"
      fi
    done > "$WORK/glibc.txt"
  ' || true

  local parsed version release commit value
  parsed="$(parse_ozone_version "${out}/version.txt" 2>/dev/null)" || parsed="||"
  IFS='|' read -r version release commit <<< "${parsed}"
  if [[ "$(cat "${out}/version.rc" 2>/dev/null)" != 0 ]] || [[ -z "${version}" ]]; then
    record runtime FAIL "ozone version failed, see ${out}/version.txt"
  elif [[ "${version}" != "${VERSION}" ]]; then
    record runtime FAIL "ozone version reports ${version}, expected ${VERSION}"
  elif [[ -n "${TAG_COMMIT:-}" ]] && [[ "${commit}" != "${TAG_COMMIT}" ]]; then
    record runtime FAIL "ozone version commit ${commit:-unknown} is not ${TAG_NAME} (${TAG_COMMIT})"
  elif [[ -n "${TAG_COMMIT:-}" ]]; then
    record runtime PASS "ozone version ${version} (${release}), commit ${commit} = ${TAG_NAME}"
  else
    record runtime PASS "ozone version ${version} (${release})"
    record runtime INFO "commit ${commit:-unknown} not compared: no tag"
  fi

  if [[ -n "${version}" ]]; then
    check_version_details "$(parse_ratis_and_repo "${out}/version.txt")"
  fi

  value="$(native_value "${out}/checknative.txt" rocks-tools 2>/dev/null)" || true
  if [[ "${value}" == true ]]; then
    record runtime PASS "checknative: rocks-tools true"
  else
    record runtime FAIL "checknative: rocks-tools ${value:-missing}, see ${out}/checknative.txt"
  fi
  value="$(native_value "${out}/checknative.txt" hadoop 2>/dev/null)" || true
  if [[ -d "${BIN_DIR}/lib/native" ]]; then
    if [[ "${value}" == true ]]; then
      record runtime PASS "checknative: hadoop true"
    else
      record runtime FAIL "checknative: hadoop ${value:-missing} although lib/native is bundled"
    fi
  else
    record runtime INFO "checknative: hadoop ${value:-missing} (no lib/native in this release)"
  fi
  record runtime INFO "checknative: ISA-L $(native_value "${out}/checknative.txt" ISA-L 2>/dev/null), OpenSSL $(native_value "${out}/checknative.txt" OpenSSL 2>/dev/null) (not required)"

  local name state glibc glibcxx found_rocks=0 bad=0
  while read -r name state glibc glibcxx; do
    if [[ "${state}" != readable ]]; then
      record runtime INFO "${name}: objdump cannot read it (other architecture?)"
      continue
    fi
    if [[ "${name}" == libozone_rocksdb_tools.so ]] && [[ "${glibc}" != none ]]; then
      found_rocks=1
    fi
    if [[ "${glibc}" != none ]] && ! version_le "${glibc}" "${GLIBC_MAX}"; then
      record runtime FAIL "${name} needs GLIBC ${glibc} > ${GLIBC_MAX}"
      bad=1
    fi
    if [[ "${glibcxx}" != none ]] && ! version_le "${glibcxx}" "${GLIBCXX_MAX}"; then
      record runtime FAIL "${name} needs GLIBCXX ${glibcxx} > ${GLIBCXX_MAX}"
      bad=1
    fi
    echo "${name}: GLIBC ${glibc}, GLIBCXX ${glibcxx}" >&2
  done < <(cat "${out}/glibc.txt" 2>/dev/null)
  if [[ ${found_rocks} -eq 0 ]]; then
    record runtime FAIL "no GLIBC symbols found in libozone_rocksdb_tools.so, see ${out}/glibc.txt"
  elif [[ ${bad} -eq 0 ]]; then
    record runtime PASS "native libraries need at most GLIBC ${GLIBC_MAX} and GLIBCXX ${GLIBCXX_MAX}"
  fi
}

# Status 0 if a Maven log shows a download problem rather than a real failure.
is_network_error() {
  grep -qE 'Could not transfer artifact|Premature end of Content-Length|Remote host terminated the handshake|Connection reset|Read timed out' "$1"
}

# Prints the ":module" from Maven's "-rf :module" hint, or nothing.
resume_module() {
  { grep -oE -e '-rf :[^ ]+' "$1" || true; } | tail -n 1 | cut -c5-
}

# Prints how to run a Maven command in the build tree by hand, the same way
# run_linux would. It creates the build-done marker only if Maven succeeds.
manual_mvn_command() {
  local src="build/ozone-${VERSION}-src"
  if [[ "$(linux_runner)" == host ]]; then
    echo "cd $(printf '%q' "${WORK_DIR}/${src}") && mvn -B -Dmaven.repo.local=$(printf '%q' "${WORK_DIR}/m2") $* && touch $(printf '%q' "${WORK_DIR}/build-done")"
  else
    echo "docker run --rm -it --platform linux/amd64 -v $(printf '%q' "${WORK_DIR}:/work") -w /work/${src} ${IMAGE} bash -c 'mvn -B -Dmaven.repo.local=/work/m2 $* && touch /work/build-done'"
  fi
}

check_build() {
  if [[ "$(linux_runner)" == none ]]; then
    record build SKIPPED "needs Linux amd64 (with JDK 17+ and Maven) or Docker"
    return 0
  fi
  if rc_unverified; then
    record build SKIPPED "signatures or checksums failed, not running code from the RC"
    return 0
  fi
  ensure_artifacts
  local tarball="${DL_DIR}/ozone-${VERSION}-src.tar.gz"
  local src="build/ozone-${VERSION}-src"
  local dist="${WORK_DIR}/${src}/hadoop-ozone/dist/target/ozone-${VERSION}.tar.gz"
  local build_args="-DskipTests -Prelease,dist -Dtar -Drocks_tools_native"
  local module start
  if [[ ! -f "${tarball}" ]]; then
    record build FAIL "no src tarball"
    return 0
  fi
  # Separate copy, so the build does not change what the other checks read.
  if [[ ! -d "${WORK_DIR}/build" ]] && ! extract "${tarball}" "${WORK_DIR}/build"; then
    record build FAIL "cannot extract ${tarball}"
    return 0
  fi
  mkdir -p "${WORK_DIR}/m2"
  start=${SECONDS}

  # RAT runs on the fresh tree, before the build adds generated files. The
  # result is kept outside target/ because the build cleans it.
  if [[ ! -f "${WORK_DIR}/rat-done" ]]; then
    run_linux "" "${WORK_DIR}" "cd \"\$WORK/${src}\" && mvn -B -fn -Dmaven.repo.local=\"\$WORK/m2\" org.apache.rat:apache-rat-plugin:check" \
      > "${WORK_DIR}/rat.log" 2>&1 || true
    if is_network_error "${WORK_DIR}/rat.log"; then
      echo "RAT stopped on a download error, see ${WORK_DIR}/rat.log. Re-run the same verify-rc.sh command to retry." >&2
      die "network error during RAT"
    fi
    (cd "${WORK_DIR}/${src}" && find . -name rat.txt | wc -l | tr -d ' ') > "${WORK_DIR}/rat-count"
    (cd "${WORK_DIR}/${src}" && grep -r --include=rat.txt '!????' . || true) > "${WORK_DIR}/rat-report.txt"
    touch "${WORK_DIR}/rat-done"
  fi
  if [[ "$(cat "${WORK_DIR}/rat-count")" -eq 0 ]]; then
    record rat FAIL "no rat.txt produced, see ${WORK_DIR}/rat.log"
  elif [[ -s "${WORK_DIR}/rat-report.txt" ]]; then
    record rat FAIL "files without license header: $(short_list "${WORK_DIR}/rat-report.txt")"
  else
    record rat PASS "$(cat "${WORK_DIR}/rat-count") modules, no files without license header"
  fi

  # The marker, not the tarball: modules after the dist module may have failed.
  if [[ -f "${WORK_DIR}/build-done" ]] && [[ -f "${dist}" ]]; then
    record build PASS "reusing existing build output ${dist}"
    return 0
  fi
  rm -f "${WORK_DIR}/build-done"
  echo "Building from the src tarball with an empty Maven repo (takes a while), log: ${WORK_DIR}/build.log" >&2
  if run_linux "" "${WORK_DIR}" "cd \"\$WORK/${src}\" && mvn -B -Dmaven.repo.local=\"\$WORK/m2\" clean install ${build_args}" \
      > "${WORK_DIR}/build.log" 2>&1 && [[ -f "${dist}" ]]; then
    touch "${WORK_DIR}/build-done"
    record build PASS "mvn clean install ${build_args} in $(( (SECONDS - start) / 60 )) min, m2 $(du -sh "${WORK_DIR}/m2" | cut -f1)"
    return 0
  fi
  tail -n 50 "${WORK_DIR}/build.log" >&2
  if is_network_error "${WORK_DIR}/build.log"; then
    module="$(resume_module "${WORK_DIR}/build.log")"
    echo "The build stopped on a download error. To resume it, run:" >&2
    echo "  $(manual_mvn_command install ${build_args} ${module:+-rf ${module}})" >&2
    echo "then re-run the same verify-rc.sh command." >&2
    die "network error during build, see ${WORK_DIR}/build.log"
  fi
  record build FAIL "build failed, see ${WORK_DIR}/build.log"
}

# Size of a directory in KB, 0 if it does not exist.
size_kb() {
  if [[ -e "$1" ]]; then
    du -sk "$1" | cut -f1
  else
    echo 0
  fi
}

# Compares tarball and directory sizes with the previous release (INFO only).
check_size() {
  ensure_bin || return 0
  local prev="${WORK_DIR}/previous"
  local base="${PREVIOUS_URL}${PREVIOUS}/"
  local report="${WORK_DIR}/size.txt"
  local name old new dir
  mkdir -p "${prev}"
  for name in "ozone-${PREVIOUS}-src.tar.gz" "ozone-${PREVIOUS}.tar.gz"; do
    if ! fetch_file "${name}" "${base}" "${prev}"; then
      record size INFO "no ${name} at ${base}, sizes not compared"
      return 0
    fi
  done
  if ! extract "${prev}/ozone-${PREVIOUS}.tar.gz" "${prev}/bin" || [[ ! -d "${prev}/bin/ozone-${PREVIOUS}" ]]; then
    record size INFO "cannot extract ozone-${PREVIOUS}.tar.gz, sizes not compared"
    return 0
  fi

  {
    printf '%-24s %14s %14s %14s\n' "" "${PREVIOUS}" "${VERSION}" "difference"
    for name in "-src.tar.gz" ".tar.gz"; do
      old="$(wc -c < "${prev}/ozone-${PREVIOUS}${name}" | tr -d ' ')"
      new="$(wc -c < "${DL_DIR}/ozone-${VERSION}${name}" | tr -d ' ')"
      printf '%-24s %14s %14s %+14d\n' "ozone-*${name} (bytes)" "${old}" "${new}" "$((new - old))"
    done
    for dir in $( (cd "${prev}/bin/ozone-${PREVIOUS}" && find . -mindepth 1 -maxdepth 1 -type d; cd "${BIN_DIR}" && find . -mindepth 1 -maxdepth 1 -type d) | cut -c3- | sort -u) share/ozone/lib; do
      old="$(size_kb "${prev}/bin/ozone-${PREVIOUS}/${dir}")"
      new="$(size_kb "${BIN_DIR}/${dir}")"
      printf '%-24s %14s %14s %+14d\n' "${dir} (KB)" "${old}" "${new}" "$((new - old))"
    done
  } > "${report}"
  cat "${report}" >&2
  old="$(size_kb "${prev}/bin/ozone-${PREVIOUS}/share/ozone/lib")"
  new="$(size_kb "${BIN_DIR}/share/ozone/lib")"
  record size INFO "share/ozone/lib $((new - old)) KB vs ${PREVIOUS}, see ${report}"
}

cleanup() {
  local rc=$?
  if [[ -n "${LINKS_DIR:-}" ]]; then
    rm -rf "${LINKS_DIR}"
  fi
  if [[ -n "${WORK_DIR:-}" ]] && [[ -d "${WORK_DIR}/gnupg" ]]; then
    gpgconf --homedir "${WORK_DIR}/gnupg" --kill gpg-agent >/dev/null 2>&1 || true
  fi
  # A command failed under set -e: show what ran so far, never a plain exit 1.
  if [[ -z "${FINISHED:-}" ]]; then
    if [[ ${#RESULT_CHECK[@]} -gt 0 ]]; then
      print_summary
    fi
    echo "ERROR: unexpected failure (exit code ${rc}), later checks did not run" >&2
    exit 2
  fi
}

main() {
  FINISHED=""
  parse_args "$@"
  require_tools curl gpg tar git perl cmp diff
  trap cleanup EXIT
  init_work_dir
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
  FINISHED=1
  exit "$(exit_status)"
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  set -euo pipefail
  main "$@"
fi
