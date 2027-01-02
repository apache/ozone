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
# and bin tarballs, and the src tarball against the RC tag. It only reads: it
# needs no keys or accounts, and writes only to its work directory (temporary
# keyring, extracted tarballs).
#
# Run it from a git checkout of Ozone (master recommended), not from the RC's
# src tarball. See usage() for options.
#
# A check reports PASS only if it was done and found nothing wrong; one that
# cannot be done says so. Problems found before checking (bad arguments, a
# missing tool, a network error, no tarballs at the source) exit 2. A local
# error while checking, like a full disk, may show as FAIL, with the error
# printed above it.

CHECKS="signatures checksums src tag bin"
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
  --work-dir <dir>       use this directory, empty or from an earlier run
                         (default: a new temporary one)
  --only <checks>        run only these checks (comma-separated)
  --skip <checks>        skip these checks (comma-separated)
  -h, --help             show this help

Checks: ${CHECKS// /,}

Exit codes: 0 no FAIL, 1 at least one FAIL, 2 the RC could not be checked
(bad arguments, no tarballs at the source, missing tool, network error).
No tag for the RC is a FAIL; use --skip tag before the tag is pushed.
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
  WORK_DIR=""
  ONLY=""
  SKIP=""
  local positional=()

  while [[ $# -gt 0 ]]; do
    case "$1" in
      --source|--work-dir|--only|--skip)
        if [[ $# -lt 2 ]]; then
          die "missing value for $1"
        fi
        case "$1" in
          --source) SOURCE="$2" ;;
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

  ONLY="${ONLY// /}"
  SKIP="${SKIP// /}"
  validate_checks "${ONLY}"
  validate_checks "${SKIP}"
  local name selected=""
  for name in ${CHECKS}; do
    if check_enabled "${name}"; then
      selected=1
    fi
  done
  if [[ -z "${selected}" ]]; then
    die "no check selected (known: ${CHECKS// /,})"
  fi

  if [[ -z "${SOURCE}" ]]; then
    SOURCE="$(default_source "${VERSION}" "${RC}")"
  elif [[ "${SOURCE}" == *://* ]] && [[ "${SOURCE}" != */ ]]; then
    SOURCE="${SOURCE}/"
  fi
}

check_enabled() {
  local name="$1"
  if [[ -n "${ONLY}" ]] && [[ ",${ONLY}," != *",${name},"* ]]; then
    return 1
  fi
  if [[ ",${SKIP}," == *",${name},"* ]]; then
    return 1
  fi
  return 0
}

# Creates the work dir, or checks that an existing one was used for the same
# RC and source (RC0 and RC1 files have the same names). Refuses any other
# non-empty directory, since a run replaces folders in it.
init_work_dir() {
  if [[ -z "${WORK_DIR}" ]]; then
    WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/verify-rc.XXXXXX")"
  fi
  mkdir -p "${WORK_DIR}"
  WORK_DIR="$(cd "${WORK_DIR}" >/dev/null && pwd)"
  local stamp="${WORK_DIR}/.verify-rc"
  local expected
  expected="$(printf 'version=%s\nrc=%s\nsource=%s\ngit=%s\n' "${VERSION}" "${RC}" "${SOURCE}" "${GIT_URL}")"
  if [[ -f "${stamp}" ]]; then
    if [[ "$(cat "${stamp}")" != "${expected}" ]]; then
      die "work dir ${WORK_DIR} was used for another RC or source: $(tr '\n' ' ' < "${stamp}")"
    fi
  elif [[ -n "$(ls -A "${WORK_DIR}")" ]]; then
    # Each run replaces src/, bin/ and other folders in it.
    die "work dir ${WORK_DIR} is not empty and not a verify-rc work dir"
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

# Succeeds if <check> has a FAIL or WARNING recorded, by any function.
has_problem() {
  local i
  for i in ${RESULT_CHECK[@]+"${!RESULT_CHECK[@]}"}; do
    if [[ "${RESULT_CHECK[i]}" == "$1" ]] && [[ "${RESULT_STATUS[i]}" == FAIL || "${RESULT_STATUS[i]}" == WARNING ]]; then
      return 0
    fi
  done
  return 1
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

# Copies or downloads one file of the RC into DL_DIR, replacing any copy from
# an earlier run: the RC files may have changed since. Returns 1 if the source
# does not have the file.
fetch_file() {
  local name="$1"
  local base="${SOURCE}"
  local dest="${DL_DIR}/${name}"
  rm -f "${dest}"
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
    # Callers test the result, so set -e does not stop a failed copy here.
    if ! run_cmd cp "${base}/${name}" "${dest}.part"; then
      rm -f "${dest}.part"
      die "cannot copy ${base}/${name}"
    fi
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
  if [[ ! -f "${DL_DIR}/ozone-${VERSION}-src.tar.gz" ]] && [[ ! -f "${DL_DIR}/ozone-${VERSION}.tar.gz" ]]; then
    die "no ozone-${VERSION} tarballs at ${SOURCE}: check the version, rc and --source"
  fi
  if [[ ${missing} -eq 0 ]]; then
    record files PASS "tarballs, .asc and .sha512 present"
  fi
}

# Extracts a tarball into a new <dest>, via <dest>.tmp so that a failed or
# interrupted extraction is never used. bsdtar (macOS) hides AppleDouble ._*
# entries unless told otherwise.
extract() {
  local tarball="$1"
  local dest="$2"
  rm -rf "${dest}" "${dest}.tmp"
  mkdir -p "${dest}.tmp"
  local opts=()
  local version
  version="$(tar --version 2>&1)" || true
  if [[ "${version}" == *bsdtar* ]]; then
    opts=(--options '!mac-ext')
  elif [[ "${version}" == *"GNU tar"* ]]; then
    # Tarballs made on macOS carry LIBARCHIVE.xattr.* headers, one warning per file.
    opts=(--warning=no-unknown-keyword)
  fi
  if ! run_cmd tar ${opts[@]+"${opts[@]}"} -xzf "${tarball}" -C "${dest}.tmp"; then
    rm -rf "${dest}.tmp"
    return 1
  fi
  # Entries without read permission would make find and cmp fail.
  chmod -R u+rwX "${dest}.tmp"
  mv "${dest}.tmp" "${dest}"
}

# Prints the SHA512 of a file in lowercase hex. Returns 1 if the tool fails.
sha512_hex() {
  local out
  if command -v shasum >/dev/null 2>&1; then
    out="$(run_cmd shasum -a 512 "$1")" || return 1
  else
    out="$(run_cmd sha512sum "$1")" || return 1
  fi
  out="$(echo "${out%% *}" | tr '[:upper:]' '[:lower:]')"
  [[ "${out}" =~ ^[0-9a-f]{128}$ ]] || return 1
  echo "${out}"
}

# Prints the SHA512 from a "gpg --print-mds" file: the value may span several
# lines, continuation lines start with spaces. With a long file name, gpg puts
# "SHA512 = " at the start of its own line.
mds_sha512() {
  perl -ne '
    if (/(^| )SHA512 = /) { $found = 1; s/^.*SHA512 = //; print; next }
    $found = 0 if $found && /^[^ ]/;
    print if $found;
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

# A detached ASCII-armored signature. gpg rejects a signed message that
# carries its own data, so this makes the FAIL say why.
is_detached_signature() {
  local first
  first="$(head -n 1 "$1" | tr -d '\r')"
  [[ "${first}" == "-----BEGIN PGP SIGNATURE-----" ]]
}

check_signatures() {
  ensure_artifacts
  local gnupg="${WORK_DIR}/gnupg"
  local keys="${WORK_DIR}/KEYS"
  if [[ -d "${gnupg}" ]]; then
    gpgconf --homedir "${gnupg}" --kill gpg-agent >/dev/null 2>&1 || true
    rm -rf "${gnupg}"
  fi
  mkdir -p "${gnupg}"
  chmod 700 "${gnupg}"
  # Always downloaded again: the release manager may have just added a key.
  if ! run_cmd curl -fsSL -o "${keys}.part" "${KEYS_URL}"; then
    rm -f "${keys}.part"
    die "cannot download ${KEYS_URL}"
  fi
  mv "${keys}.part" "${keys}"
  # Some old keys in KEYS may fail to import, that is not an error here.
  run_cmd gpg --homedir "${gnupg}" --batch --quiet --import "${keys}" || true
  gpg --homedir "${gnupg}" --batch --with-colons --list-keys > "${gnupg}/keys.txt" 2>/dev/null || true
  if ! grep -q '^pub:' "${gnupg}/keys.txt"; then
    die "no key imported from ${KEYS_URL}"
  fi

  local name file asc log status fpr pk_algo info len uid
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
    log="${WORK_DIR}/gpg-${name}.log"
    # Only keys from KEYS, even if a system gpg.conf turns on auto-key-retrieve.
    status="$(run_cmd gpg --homedir "${gnupg}" --batch --no-auto-key-retrieve --status-fd 1 --verify "${asc}" "${file}" 2>"${log}")" || true
    # No signature looked at and an error, or no output at all: gpg itself is broken.
    if [[ "${status}" != *"[GNUPG:] NEWSIG"* ]] && [[ -z "${status}" || "${status}" == *"[GNUPG:] ERROR "* ]]; then
      cat "${log}" >&2
      die "gpg could not verify ${name}, see the gpg output above"
    fi
    if ! signature_status_ok "${status}"; then
      # gpg tells why: unknown key (not in KEYS), bad signature, expired key...
      cat "${log}" >&2
      record signatures FAIL "bad, unknown, expired or revoked signature: ${name}"
      continue
    fi
    fpr="$(echo "${status}" | perl -lane 'print $F[2] if $F[1] eq "VALIDSIG"')"
    pk_algo="$(echo "${status}" | perl -lane 'print $F[8] if $F[1] eq "VALIDSIG"')"
    info="$(gpg --homedir "${gnupg}" --batch --with-colons --list-keys "${fpr}" 2>/dev/null | FPR="${fpr}" perl -F: -lane '
      $len = $F[2] if $F[0] eq "pub" || $F[0] eq "sub";
      $key_len = $len if $F[0] eq "fpr" && $F[9] eq $ENV{FPR};
      $uid = $F[9] if $F[0] eq "uid" && $uid eq "";
      END { print "$key_len:$uid" }')" || true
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
    actual="$(sha512_hex "${file}")" || die "cannot compute the SHA512 of ${file}"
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

# Records FAIL for anything next to the expected top-level
# directory of an extracted tarball: only that directory is checked.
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

# Extracts a tarball. If that fails, records FAIL when the tarball is broken,
# but exits 2 when it can be read: then the problem is local (a full disk...).
extract_or_fail() {
  local tarball="$1"
  local dest="$2"
  local check="$3"
  if extract "${tarball}" "${dest}"; then
    return 0
  fi
  if tar -tzf "${tarball}" >/dev/null 2>&1; then
    die "${tarball} is readable but could not be extracted to ${dest} (disk full?)"
  fi
  record "${check}" FAIL "cannot extract ${tarball}"
  return 1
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
  extract_or_fail "${tarball}" "${WORK_DIR}/src" src || return 1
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
  elif TAG_COMMIT="$(git -C "${REPO_ROOT}" rev-parse -q --verify "refs/tags/${rc_tag}^{commit}")"; then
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
    # The src tarball has LF line endings; a voter's core.autocrlf must not change the tag's.
    if ! git -C "${TAG_GIT_DIR}" -c core.autocrlf=false -c core.eol=lf archive "${TAG_COMMIT}" \
        | tar -x -C "${TAG_DIR}.tmp"; then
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

# Compares two files by content and executable bit; symlinks by their
# target, never following them. A file missing on either side differs.
same_entry() {
  if [[ -L "$1" ]] || [[ -L "$2" ]]; then
    [[ -L "$1" ]] && [[ -L "$2" ]] && [[ "$(readlink "$1")" == "$(readlink "$2")" ]]
    return
  fi
  [[ -f "$1" ]] && [[ -f "$2" ]] || return 1
  local x1="" x2="" rc=0
  if [[ -z "${NO_EXEC_BIT:-}" ]]; then
    [[ -x "$1" ]] && x1=1
    [[ -x "$2" ]] && x2=1
  fi
  [[ "${x1}" == "${x2}" ]] || return 1
  cmp -s "$1" "$2" || rc=$?
  # cmp -s prints nothing, even on an error
  if [[ ${rc} -gt 1 ]]; then
    die "cannot compare $1 and $2 (cmp exit code ${rc})"
  fi
  return "${rc}"
}

# How to treat a file that is in the src tarball but not in the tag.
classify_tarball_only() {
  case "$1" in
    licenses/LICENSE-*.txt) echo LICENSE ;;
    dependency-reduced-pom.xml|*/dependency-reduced-pom.xml) echo INFO ;;
    *) echo FAIL ;;
  esac
}

# How to treat a file that is in the tag but not in the src tarball: INFO for
# files that ozone-src.xml or Maven's default excludes leave out, WARNING for
# .mvn files that releases before 2.3.0 did not package, FAIL for the rest.
classify_tag_only() {
  case "$1" in
    .github/*|.asf.yaml|.gitattributes|.gitignore|*/.gitignore|CLAUDE.md) echo INFO ;;
    .mvn/develocity.xml|.mvn/extensions.xml) echo WARNING ;;
    *) echo FAIL ;;
  esac
}

check_src() {
  ensure_src || return 0
  local out="${WORK_DIR}/check-src"
  mkdir -p "${out}"

  (cd "${SRC_DIR}" && find . -name pom.xml.versionsBackup | sed 's|^\./||') > "${out}/versions-backup.txt"
  (cd "${WORK_DIR}/src" && find . -name '._*' | sed 's|^\./||') > "${out}/apple-double.txt"
  (cd "${SRC_DIR}" && grep_or_none -rl --include=pom.xml -e '-SNAPSHOT' . | sed 's|^\./||') > "${out}/snapshot-poms.txt"
  if [[ -s "${out}/versions-backup.txt" ]]; then
    record src FAIL "pom.xml.versionsBackup files: $(short_list "${out}/versions-backup.txt")"
  fi
  if [[ -s "${out}/apple-double.txt" ]]; then
    record src FAIL "AppleDouble ._* files: $(short_list "${out}/apple-double.txt")"
  fi
  if [[ -s "${out}/snapshot-poms.txt" ]]; then
    record src FAIL "pom.xml with -SNAPSHOT: $(short_list "${out}/snapshot-poms.txt")"
  fi
  local missing="" f
  for f in LICENSE.txt NOTICE.txt pom.xml; do
    if [[ ! -f "${SRC_DIR}/${f}" ]]; then
      missing+="${f} "
    fi
  done
  if [[ -n "${missing}" ]]; then
    record src FAIL "missing: ${missing% }"
  fi

  # Binary files are allowed only if they are in the git tag too.
  local binaries
  list_binary_files "${SRC_DIR}" > "${out}/binary.txt"
  binaries="$(wc -l < "${out}/binary.txt" | tr -d ' ') binary files, all in the tag"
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
      fi
    else
      record src WARNING "binary files not compared, no tag: $(short_list "${out}/binary.txt")"
    fi
  fi

  if ! has_problem src; then
    record src PASS "no versionsBackup, ._* or SNAPSHOT poms (${binaries})"
  fi
}

check_tag() {
  if ! ensure_src; then
    record tag SKIPPED "not compared: src tarball not available"
    return 0
  fi
  if ! ensure_tag; then
    record tag FAIL "no tag ozone-${VERSION}-RC${RC} or ozone-${VERSION} at ${GIT_URL} or in ${REPO_ROOT}"
    return 0
  fi
  local out="${WORK_DIR}/check-tag"
  local licenses="hadoop-ozone/dist/src/main/license/src/licenses"
  local f
  mkdir -p "${out}"
  (cd "${SRC_DIR}" && find . \( -type f -o -type l \) | sed 's|^\./||' | LC_ALL=C sort) > "${out}/src-files.txt"
  (cd "${TAG_DIR}" && find . \( -type f -o -type l \) | sed 's|^\./||' | LC_ALL=C sort) > "${out}/tag-files.txt"
  LC_ALL=C comm -12 "${out}/src-files.txt" "${out}/tag-files.txt" > "${out}/both.txt"
  LC_ALL=C comm -23 "${out}/src-files.txt" "${out}/tag-files.txt" > "${out}/only-src.txt"
  LC_ALL=C comm -13 "${out}/src-files.txt" "${out}/tag-files.txt" > "${out}/only-tag.txt"
  if [[ ! -s "${out}/both.txt" ]]; then
    record tag FAIL "no file in common with ${TAG_NAME}"
  fi
  : > "${out}/differ.txt"
  : > "${out}/unexpected.txt"
  : > "${out}/generated.txt"
  : > "${out}/not-packaged.txt"
  : > "${out}/missing.txt"
  : > "${out}/old-missing.txt"

  # On a noexec mount -x is false for every file, so the bit cannot be compared.
  : > "${out}/exec-probe"
  chmod +x "${out}/exec-probe"
  NO_EXEC_BIT=""
  if [[ ! -x "${out}/exec-probe" ]]; then
    NO_EXEC_BIT=1
    record tag WARNING "executable bit not compared: ${WORK_DIR} does not allow running files"
  fi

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

  while IFS= read -r f; do
    case "$(classify_tag_only "${f}")" in
      INFO) echo "${f}" >> "${out}/not-packaged.txt" ;;
      WARNING) echo "${f}" >> "${out}/old-missing.txt" ;;
      *) echo "${f}" >> "${out}/missing.txt" ;;
    esac
  done < "${out}/only-tag.txt"

  if [[ -s "${out}/differ.txt" ]]; then
    record tag FAIL "files differ from ${TAG_NAME}: $(short_list "${out}/differ.txt")"
  fi
  if [[ -s "${out}/unexpected.txt" ]]; then
    record tag FAIL "files only in the src tarball: $(short_list "${out}/unexpected.txt")"
  fi
  if [[ -s "${out}/generated.txt" ]]; then
    record tag INFO "generated files only in the src tarball: $(short_list "${out}/generated.txt")"
  fi
  if [[ -s "${out}/missing.txt" ]]; then
    record tag FAIL "files in ${TAG_NAME} but not in the src tarball: $(short_list "${out}/missing.txt")"
  fi
  if [[ -s "${out}/old-missing.txt" ]]; then
    record tag WARNING "files in ${TAG_NAME} but not in the src tarball, not packaged before 2.3.0: $(short_list "${out}/old-missing.txt")"
  fi
  if [[ -s "${out}/not-packaged.txt" ]]; then
    record tag INFO "$(wc -l < "${out}/not-packaged.txt" | tr -d ' ') files only in the tag (never packaged): $(short_list "${out}/not-packaged.txt")"
  fi
  if ! has_problem tag; then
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
  extract_or_fail "${tarball}" "${WORK_DIR}/bin" bin || return 1
  check_top_level "${WORK_DIR}/bin" "ozone-${VERSION}" bin
  if [[ ! -d "${BIN_DIR}" ]]; then
    record bin FAIL "bin tarball has no top-level ozone-${VERSION} directory"
    return 1
  fi
  BIN_STATE=ok
}

# grep that fails only on an error (exit 2), not when nothing matches (exit 1).
grep_or_none() {
  local rc=0
  grep "$@" || rc=$?
  [[ ${rc} -le 1 ]]
}

# Lists the jars of a distribution without versions, the same way as
# hadoop-ozone/dist/src/main/license/update-jar-report.sh.
jar_report() {
  (cd "$1" && find . -type f -name "*.jar" | cut -c3- \
    | perl -wpl -e 's/-[0-9]+(\.[0-9]+)*(-([0-9a-z]+-)?SNAPSHOT)?+//g; s/\.v\d+\.jar/.jar/g;' \
    | grep_or_none -v -e jacoco -e hdds-test-utils | sort)
}

check_bin() {
  ensure_bin || return 0
  local out="${WORK_DIR}/check-bin"
  local lib="${BIN_DIR}/share/ozone/lib"
  local count f missing=""
  mkdir -p "${out}"

  for f in LICENSE.txt NOTICE.txt; do
    if [[ ! -f "${BIN_DIR}/${f}" ]]; then
      missing+="${f} "
    fi
  done
  if [[ -n "${missing}" ]]; then
    record bin FAIL "missing: ${missing% }"
  fi

  (cd "${WORK_DIR}/bin" && find . -name '*-SNAPSHOT*' | sed 's|^\./||') > "${out}/snapshot.txt"
  (cd "${WORK_DIR}/bin" && find . -name '._*' | sed 's|^\./||') > "${out}/apple-double.txt"
  if [[ -s "${out}/snapshot.txt" ]]; then
    record bin FAIL "SNAPSHOT files: $(short_list "${out}/snapshot.txt")"
  fi
  if [[ -s "${out}/apple-double.txt" ]]; then
    record bin FAIL "AppleDouble ._* files: $(short_list "${out}/apple-double.txt")"
  fi

  if [[ -d "${lib}" ]]; then
    (cd "${lib}" && find . -maxdepth 1 -type f \( -name 'hdds-*.jar' -o -name 'ozone-*.jar' \) | sed 's|^\./||' | LC_ALL=C sort) > "${out}/ozone-jars.txt"
  else
    : > "${out}/ozone-jars.txt"
  fi
  count="$(wc -l < "${out}/ozone-jars.txt" | tr -d ' ')"
  if [[ "${count}" -eq 0 ]]; then
    record bin FAIL "no hdds-* or ozone-* jars in share/ozone/lib"
  else
    SUFFIX="-${VERSION}.jar" perl -lne 'print unless /\Q$ENV{SUFFIX}\E\z/' "${out}/ozone-jars.txt" \
      > "${out}/wrong-version.txt"
    if [[ -s "${out}/wrong-version.txt" ]]; then
      record bin FAIL "Ozone jars not at version ${VERSION}: $(short_list "${out}/wrong-version.txt")"
    fi
  fi

  # A jar missing from jar-report.txt may be missing from LICENSE too; one
  # listed but not shipped only makes LICENSE longer.
  local report
  if ! ensure_src; then
    record bin FAIL "jar-report.txt not compared: src tarball not available"
  elif report="${SRC_DIR}/hadoop-ozone/dist/src/main/license/jar-report.txt"; [[ ! -f "${report}" ]]; then
    record bin FAIL "jar-report.txt not compared: not in the src tarball"
  else
    tr -d ' \t\r' < "${report}" | LC_ALL=C sort -u > "${out}/jar-report.txt"
    jar_report "${BIN_DIR}" | LC_ALL=C sort -u > "${out}/jars.txt"
    LC_ALL=C comm -13 "${out}/jar-report.txt" "${out}/jars.txt" > "${out}/not-in-report.txt"
    LC_ALL=C comm -23 "${out}/jar-report.txt" "${out}/jars.txt" > "${out}/not-shipped.txt"
    if [[ -s "${out}/not-in-report.txt" ]]; then
      record bin FAIL "jars not in jar-report.txt, check that LICENSE covers them: $(short_list "${out}/not-in-report.txt")"
    fi
    if [[ -s "${out}/not-shipped.txt" ]]; then
      record bin WARNING "jars in jar-report.txt but not in the tarball: $(short_list "${out}/not-shipped.txt")"
    fi
  fi

  if ! has_problem bin; then
    record bin PASS "no SNAPSHOT or ._* files, ${count} Ozone jars at ${VERSION}, jar-report.txt matches"
  fi
}

cleanup() {
  local rc=$?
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
  set -euo pipefail
  FINISHED=""
  parse_args "$@"
  require_tools curl gpg tar gzip git perl cmp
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
  main "$@"
fi
