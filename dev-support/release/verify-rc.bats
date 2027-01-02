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

# Tests for the helper functions of verify-rc.sh.
#
# Usage:
#     hadoop-ozone/dev-support/checks/bats.sh dev-support/release/verify-rc.bats

: ${TOOLS_DIR:="${BATS_ROOT}/../.."}
load ${TOOLS_DIR}/bats/bats-support/load.bash
load ${TOOLS_DIR}/bats/bats-assert/load.bash

setup() {
  # user settings like commit.gpgsign must not affect the test repos
  export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
  source dev-support/release/verify-rc.sh
}

@test "default source uses lowercase rc directory" {
  run default_source 2.3.0 0
  assert_output 'https://dist.apache.org/repos/dist/dev/ozone/2.3.0-rc0/'
}

@test "missing arguments exit 2" {
  run dev-support/release/verify-rc.sh 2.3.0
  assert_failure 2
}

@test "a source without the tarballs exits 2" {
  mkdir -p "${BATS_TEST_TMPDIR}/empty"
  run dev-support/release/verify-rc.sh --source "${BATS_TEST_TMPDIR}/empty" --work-dir "${BATS_TEST_TMPDIR}/w" 9.9.9 0
  assert_failure 2
  assert_output --partial 'no ozone-9.9.9 tarballs at'
}

@test "unknown check name in --only exits 2" {
  run dev-support/release/verify-rc.sh --only signatures,bogus 2.3.0 0
  assert_failure 2
  assert_output --partial 'bogus'
}

@test "check_enabled honors --only and --skip" {
  parse_args --only signatures,checksums --skip checksums 2.3.0 0
  check_enabled signatures
  run check_enabled checksums
  assert_failure
  run check_enabled bin
  assert_failure
  parse_args --only "signatures, checksums" 2.3.0 0
  check_enabled checksums
}

@test "selecting no check exits 2" {
  run dev-support/release/verify-rc.sh --only src --skip src 9.9.9 0
  assert_failure 2
  assert_output --partial 'no check selected'
}

@test "grep_or_none fails only on a grep error, not on no match" {
  : > "${BATS_TEST_TMPDIR}/empty"
  run grep_or_none x "${BATS_TEST_TMPDIR}/empty"
  assert_success
  run grep_or_none x "${BATS_TEST_TMPDIR}/nowhere"
  assert_failure
}

@test "exit_status is 1 only when a FAIL is recorded" {
  record a PASS ok
  record b WARNING short key
  record c INFO note
  run exit_status
  assert_output 0
  record d FAIL bad
  run exit_status
  assert_output 1
}

@test "die after a record prints the summary and exits 2" {
  run bash -c 'source dev-support/release/verify-rc.sh; record signatures PASS ok; die "network down"'
  assert_failure 2
  assert_output --partial 'signatures'
  assert_output --partial 'network down'
}

@test "work dir with spaces is accepted and reused for the same RC" {
  parse_args --work-dir "${BATS_TEST_TMPDIR}/a b" 2.3.0 0
  init_work_dir
  init_work_dir
  [ -f "${BATS_TEST_TMPDIR}/a b/.verify-rc" ]
}

@test "a non-empty dir that verify-rc did not create is refused as work dir" {
  d="${BATS_TEST_TMPDIR}/home"
  mkdir -p "$d/src"
  echo mine > "$d/src/Main.java"
  run dev-support/release/verify-rc.sh --only src --work-dir "$d" 9.9.9 0
  assert_failure 2
  assert_output --partial 'not empty and not a verify-rc work dir'
  [ "$(cat "$d/src/Main.java")" = mine ]
}

@test "work dir for another RC is refused" {
  parse_args --work-dir "${BATS_TEST_TMPDIR}/w" 2.3.0 0
  init_work_dir
  run bash -c "source dev-support/release/verify-rc.sh; parse_args --work-dir '${BATS_TEST_TMPDIR}/w' 2.3.0 1; init_work_dir"
  assert_failure 2
}

@test "local source with missing .mds and .asc" {
  d="${BATS_TEST_TMPDIR}/src"
  mkdir -p "$d"
  for f in ozone-9.9.9-src.tar.gz ozone-9.9.9.tar.gz; do
    echo x > "$d/$f"
    echo y > "$d/$f.sha512"
  done
  echo s > "$d/ozone-9.9.9-src.tar.gz.asc"
  parse_args --source "$d" --work-dir "${BATS_TEST_TMPDIR}/w" 9.9.9 0
  init_work_dir
  ensure_artifacts
  run print_summary
  assert_line --regexp '^files +FAIL .*ozone-9.9.9.tar.gz.asc'
  assert_line --regexp '^files +INFO .*mds'
}

@test "extract leaves no partial tree on failure" {
  declare -F extract
  echo 'not a tarball' > "${BATS_TEST_TMPDIR}/bad.tar.gz"
  run extract "${BATS_TEST_TMPDIR}/bad.tar.gz" "${BATS_TEST_TMPDIR}/out"
  assert_failure
  [ ! -e "${BATS_TEST_TMPDIR}/out" ]
  [ ! -e "${BATS_TEST_TMPDIR}/out.tmp" ]
}

@test "mds_sha512 joins the multi-line SHA512 field" {
  f="${BATS_TEST_TMPDIR}/x.mds"
  printf 'x.tar.gz:    MD5 = AA BB\nx.tar.gz:  SHA512 = 0123 4567 89AB\n                  CDEF\nx.tar.gz:  RMD160 = 11 22\n' > "$f"
  run mds_sha512 "$f"
  assert_output '0123456789abcdef'
  # with a long file name, gpg starts the SHA512 line without a space
  printf 'hadoop-ozone/dist/target/ozone-9.9.9-src.tar.gz:\nSHA512 = 0123 4567\n         89AB\n' > "$f"
  run mds_sha512 "$f"
  assert_output '0123456789ab'
}

# Signs the two tarballs (fake ones unless already there) with a new key of
# type $1 and writes their .sha512 and .mds; KEYS has the public key of type
# $2 (default: the signer's).
make_signed_rc() {
  t="${BATS_TEST_TMPDIR}"
  mkdir -p "$t/src"
  new_key "$t/signer" "$1"
  if [ -n "${2:-}" ]; then
    new_key "$t/other" "$2"
    gpg --homedir "$t/other" --batch --armor --export > "$t/KEYS"
  else
    gpg --homedir "$t/signer" --batch --armor --export > "$t/KEYS"
  fi
  for f in ozone-9.9.9-src.tar.gz ozone-9.9.9.tar.gz; do
    [ -f "$t/src/$f" ] || echo "$f" > "$t/src/$f"
    gpg --homedir "$t/signer" --batch --quiet --pinentry-mode loopback --passphrase '' \
      --armor --detach-sign -o "$t/src/$f.asc" "$t/src/$f"
    echo "$(sha512_hex "$t/src/$f" 2>/dev/null)  $f" > "$t/src/$f.sha512"
    (cd "$t/src" && gpg --batch --print-mds "$f" > "$f.mds")
  done
  gpgconf --homedir "$t/signer" --kill gpg-agent || true
  KEYS_URL="file://$t/KEYS"
  parse_args --only signatures,checksums --source "$t/src" --work-dir "$t/w" 9.9.9 0
  init_work_dir
}

new_key() {  # $1 = gpg home, $2 = key type
  mkdir -p "$1"
  chmod 700 "$1"
  gpg --homedir "$1" --batch --quiet --pinentry-mode loopback --passphrase '' \
    --quick-gen-key "Test RM <rm@example.org>" "$2" sign never
  gpgconf --homedir "$1" --kill gpg-agent || true
}

@test "a good signature is PASS and names the signer" {
  make_signed_rc ed25519
  check_signatures
  run print_summary
  assert_line --regexp '^signatures +PASS +ozone-9.9.9-src.tar.gz: signed by Test RM'
  assert_line --regexp '^signatures +PASS +ozone-9.9.9.tar.gz: signed by Test RM'
  refute_line --regexp '^signatures +(FAIL|WARNING)'
}

@test "a changed tarball fails the signature check" {
  make_signed_rc ed25519
  echo changed >> "$t/src/ozone-9.9.9.tar.gz"
  check_signatures
  run print_summary
  assert_line --regexp '^signatures +FAIL +bad, unknown, expired or revoked signature: ozone-9.9.9.tar.gz$'
  assert_line --regexp '^signatures +PASS +ozone-9.9.9-src.tar.gz'
}

@test "a signature by a key that is not in KEYS is FAIL" {
  make_signed_rc ed25519 ed25519
  check_signatures
  run print_summary
  assert_line --regexp '^signatures +FAIL +bad, unknown, expired or revoked signature: ozone-9.9.9-src.tar.gz$'
  refute_line --regexp '^signatures +PASS'
}

@test "a changed tarball or a .sha512 for another file name is FAIL" {
  make_signed_rc ed25519
  echo changed >> "$t/src/ozone-9.9.9.tar.gz"
  sed -i.bak 's/ozone-9.9.9-src.tar.gz$/other.tar.gz/' "$t/src/ozone-9.9.9-src.tar.gz.sha512"
  check_checksums
  run print_summary
  assert_line --regexp '^checksums +FAIL +ozone-9.9.9.tar.gz: SHA512 does not match'
  assert_line --regexp '^checksums +FAIL +ozone-9.9.9-src.tar.gz.sha512 is for other.tar.gz'
}

@test "a matching .sha512 and .mds are PASS, an .mds that does not match is FAIL" {
  make_signed_rc ed25519
  (cd "$t/src" && gpg --batch --print-mds ozone-9.9.9-src.tar.gz > ozone-9.9.9.tar.gz.mds)
  check_checksums
  run print_summary
  assert_line --regexp '^checksums +FAIL +ozone-9.9.9.tar.gz: SHA512 in ozone-9.9.9.tar.gz.mds does not match'
  assert_line --regexp '^checksums +PASS +ozone-9.9.9-src.tar.gz: .sha512 and .mds match$'
}

@test "gpg itself failing is an execution error, not a bad signature" {
  make_signed_rc ed25519
  gpg() {
    if [[ " $* " == *" --verify "* ]]; then
      echo '[GNUPG:] ERROR add_keyblock_resource 33587201'
      echo 'gpg: keyblock resource: Permission denied' >&2
      return 2
    fi
    command gpg "$@"
  }
  run check_signatures
  assert_failure 2
  assert_output --partial 'gpg could not verify ozone-9.9.9-src.tar.gz'
  assert_output --partial 'Permission denied'
  refute_output --partial 'bad, unknown, expired or revoked'
}

@test "a failed copy leaves no file behind and exits 2" {
  t="${BATS_TEST_TMPDIR}"
  mkdir -p "$t/src"
  echo full > "$t/src/ozone-9.9.9-src.tar.gz"
  run bash -c "source dev-support/release/verify-rc.sh
    cp() { echo half > \"\${@: -1}\"; return 1; }
    main --only checksums --source '$t/src' --work-dir '$t/w' 9.9.9 0"
  assert_failure 2
  assert_output --partial 'cannot copy'
  [ ! -e "$t/w/dl/ozone-9.9.9-src.tar.gz" ]
  [ ! -e "$t/w/dl/ozone-9.9.9-src.tar.gz.part" ]
}

@test "a reused work dir checks the source again, not old copies" {
  make_signed_rc ed25519
  run dev-support/release/verify-rc.sh --only checksums --source "$t/src" --work-dir "$t/w" 9.9.9 0
  assert_success
  echo changed >> "$t/src/ozone-9.9.9.tar.gz"
  run dev-support/release/verify-rc.sh --only checksums --source "$t/src" --work-dir "$t/w" 9.9.9 0
  assert_failure 1
  assert_line --regexp '^checksums +FAIL +ozone-9.9.9.tar.gz: SHA512 does not match'
}

@test "extract replaces an earlier extraction" {
  t="${BATS_TEST_TMPDIR}"
  mkdir -p "$t/a/x" "$t/b/x"
  echo old > "$t/a/x/old.txt"
  echo new > "$t/b/x/new.txt"
  tar -czf "$t/a.tar.gz" -C "$t/a" x
  tar -czf "$t/b.tar.gz" -C "$t/b" x
  extract "$t/a.tar.gz" "$t/out"
  extract "$t/b.tar.gz" "$t/out"
  [ -f "$t/out/x/new.txt" ]
  [ ! -e "$t/out/x/old.txt" ]
}

# A local repo with tag ozone-9.9.9-RC0 holding files $@ (content: "x"), and
# a src tarball with the same files; tests change one side.
make_tag_and_src() {
  r="${BATS_TEST_TMPDIR}/repo"
  t="${BATS_TEST_TMPDIR}"
  mkdir -p "$r" "$t/s/ozone-9.9.9-src" "$t/src"
  local f
  for f in "$@"; do
    mkdir -p "$(dirname "$r/$f")" "$(dirname "$t/s/ozone-9.9.9-src/$f")"
    printf 'x\n' > "$r/$f"
    printf 'x\n' > "$t/s/ozone-9.9.9-src/$f"
  done
  git -C "$r" init -q
  git -C "$r" add -A
  git -C "$r" -c user.name=t -c user.email=t@t commit -q -m init
  git -C "$r" tag ozone-9.9.9-RC0
  GIT_URL="$r"
}

check_tag_of_src() {  # packs the src tree, runs check_tag, prints the summary
  COPYFILE_DISABLE=1 tar -czf "$t/src/ozone-9.9.9-src.tar.gz" -C "$t/s" ozone-9.9.9-src
  parse_args --only tag --source "$t/src" --work-dir "$t/w" 9.9.9 0
  init_work_dir
  ensure_artifacts
  check_tag
  print_summary
}

@test "the tag is compared with LF line endings whatever the git config says" {
  make_tag_and_src A.java .gitattributes
  printf '* text=auto\n' > "$r/.gitattributes"
  cp "$r/.gitattributes" "$t/s/ozone-9.9.9-src/.gitattributes"
  git -C "$r" -c user.name=t -c user.email=t@t commit -q -am attrs
  git -C "$r" tag -f ozone-9.9.9-RC0 >/dev/null
  printf '[core]\n\tautocrlf = true\n' > "$t/gitconfig"
  export GIT_CONFIG_GLOBAL="$t/gitconfig"
  run check_tag_of_src
  assert_line --regexp '^tag +PASS'
}

@test "a failing hash tool is an execution error, not a checksum FAIL" {
  make_signed_rc ed25519
  shasum() { return 2; }
  sha512sum() { return 2; }
  run check_checksums
  assert_failure 2
  assert_output --partial 'cannot compute the SHA512 of'
  refute_output --partial 'does not match'
}

@test "a KEYS file without keys is an execution error, not a bad signature" {
  make_signed_rc ed25519
  echo '<html>Not Found</html>' > "$t/KEYS"
  run check_signatures
  assert_failure 2
  assert_output --partial 'no key imported from'
  refute_output --partial 'bad, unknown, expired or revoked'
}

@test "no RC tag is FAIL, and src then warns that binary files were not compared" {
  t="${BATS_TEST_TMPDIR}"
  mkdir -p "$t/s/ozone-9.9.9-src" "$t/src"
  for f in LICENSE.txt NOTICE.txt pom.xml; do echo x > "$t/s/ozone-9.9.9-src/$f"; done
  printf '\0\1\2' > "$t/s/ozone-9.9.9-src/blob.bin"
  COPYFILE_DISABLE=1 tar -czf "$t/src/ozone-9.9.9-src.tar.gz" -C "$t/s" ozone-9.9.9-src
  git init -q --bare "$t/repo.git"
  GIT_URL="$t/repo.git"
  parse_args --only src,tag --source "$t/src" --work-dir "$t/w" 9.9.9 0
  init_work_dir
  ensure_artifacts
  check_src
  check_tag
  run print_summary
  assert_line --regexp '^tag +FAIL +no tag ozone-9.9.9-RC0 or ozone-9.9.9'
  assert_line --regexp '^src +WARNING +binary files not compared, no tag: blob.bin$'
  refute_line --regexp '^src +PASS'
}

@test "a file that differs from the tag is FAIL" {
  make_tag_and_src A.java B.java
  echo changed > "$t/s/ozone-9.9.9-src/B.java"
  run check_tag_of_src
  assert_line --regexp '^tag +FAIL +files differ from ozone-9.9.9-RC0: B.java$'
  refute_line --regexp '^tag +PASS'
}

@test "a file only in the src tarball is FAIL" {
  make_tag_and_src A.java
  echo extra > "$t/s/ozone-9.9.9-src/C.java"
  run check_tag_of_src
  assert_line --regexp '^tag +FAIL +files only in the src tarball: C.java$'
}

@test "bundled licenses/LICENSE-*.txt are compared with their source in the tag" {
  lic=hadoop-ozone/dist/src/main/license/src/licenses
  make_tag_and_src A.java "$lic/LICENSE-same.txt" "$lic/LICENSE-other.txt"
  mkdir -p "$t/s/ozone-9.9.9-src/licenses"
  cp "$r/$lic/LICENSE-same.txt" "$t/s/ozone-9.9.9-src/licenses/"
  echo changed > "$t/s/ozone-9.9.9-src/licenses/LICENSE-other.txt"
  echo new > "$t/s/ozone-9.9.9-src/licenses/LICENSE-new.txt"
  run check_tag_of_src
  assert_line --regexp '^tag +FAIL +files differ from ozone-9.9.9-RC0: licenses/LICENSE-new.txt licenses/LICENSE-other.txt$'
}

@test "versionsBackup files and SNAPSHOT poms in the src tarball are FAIL" {
  make_tag_and_src LICENSE.txt NOTICE.txt pom.xml
  echo '<project/>' > "$t/s/ozone-9.9.9-src/pom.xml.versionsBackup"
  mkdir -p "$t/s/ozone-9.9.9-src/sub"
  echo '<version>9.9.9-SNAPSHOT</version>' > "$t/s/ozone-9.9.9-src/sub/pom.xml"
  touch "$t/s/ozone-9.9.9-src/._x"
  COPYFILE_DISABLE=1 tar -czf "$t/src/ozone-9.9.9-src.tar.gz" -C "$t/s" ozone-9.9.9-src
  parse_args --only src --source "$t/src" --work-dir "$t/w" 9.9.9 0
  init_work_dir
  ensure_artifacts
  check_src
  run print_summary
  assert_line --regexp '^src +FAIL +pom.xml.versionsBackup files: pom.xml.versionsBackup$'
  assert_line --regexp '^src +FAIL +pom.xml with -SNAPSHOT: sub/pom.xml$'
  assert_line --regexp '^src +FAIL +AppleDouble ._\* files: ozone-9.9.9-src/._x$'
  refute_line --regexp '^src +PASS'
}

@test "a binary file is FAIL only if it is not in the tag" {
  make_tag_and_src LICENSE.txt NOTICE.txt pom.xml
  printf '\0\1\2' > "$r/known.bin"
  git -C "$r" add known.bin
  git -C "$r" -c user.name=t -c user.email=t@t commit -q -m bin
  git -C "$r" tag -f ozone-9.9.9-RC0 >/dev/null
  cp "$r/known.bin" "$t/s/ozone-9.9.9-src/"
  printf '\0\1\2' > "$t/s/ozone-9.9.9-src/blob.bin"
  COPYFILE_DISABLE=1 tar -czf "$t/src/ozone-9.9.9-src.tar.gz" -C "$t/s" ozone-9.9.9-src
  parse_args --only src --source "$t/src" --work-dir "$t/w" 9.9.9 0
  init_work_dir
  ensure_artifacts
  check_src
  run print_summary
  assert_line --regexp '^src +FAIL +binary files not in ozone-9.9.9-RC0: blob.bin$'
}

@test "a jar missing from jar-report.txt or no jar-report.txt is FAIL, an extra jar in it is WARNING" {
  make_fake_rc hdds-common-9.9.9.jar
  echo share/ozone/lib/missing.jar >> "$t/s/ozone-9.9.9-src/hadoop-ozone/dist/src/main/license/jar-report.txt"
  COPYFILE_DISABLE=1 tar -czf "$t/src/ozone-9.9.9-src.tar.gz" -C "$t/s" ozone-9.9.9-src
  ensure_artifacts
  check_bin
  run print_summary
  assert_line --regexp '^bin +WARNING +jars in jar-report.txt but not in the tarball: share/ozone/lib/missing.jar$'
  refute_line --regexp '^bin +(FAIL|PASS)'
  touch "$t/b/ozone-9.9.9/share/ozone/lib/unlisted-1.0.jar"
  COPYFILE_DISABLE=1 tar -czf "$t/src/ozone-9.9.9.tar.gz" -C "$t/b" ozone-9.9.9
  ARTIFACTS_FETCHED="" BIN_STATE=""
  ensure_artifacts
  check_bin
  run print_summary
  assert_line --regexp '^bin +FAIL +jars not in jar-report.txt, check that LICENSE covers them: share/ozone/lib/unlisted.jar$'
  rm "$t/s/ozone-9.9.9-src/hadoop-ozone/dist/src/main/license/jar-report.txt"
  COPYFILE_DISABLE=1 tar -czf "$t/src/ozone-9.9.9-src.tar.gz" -C "$t/s" ozone-9.9.9-src
  ARTIFACTS_FETCHED="" SRC_STATE="" BIN_STATE=""
  ensure_artifacts
  check_bin
  run print_summary
  assert_line --regexp '^bin +FAIL +jar-report.txt not compared: not in the src tarball$'
}

@test "bin tarball problems are FAIL and there is no PASS" {
  make_fake_rc hdds-common-9.9.9.jar
  b="$t/b/ozone-9.9.9"
  touch "$b/share/ozone/lib/foo-1.0-SNAPSHOT.jar" "$b/share/ozone/lib/ozone-dot-90919.jar" "$b/share/ozone/lib/ozone-old-9.9.8.jar" "$b/._x" "$t/b/extra"
  rm "$b/NOTICE.txt"
  COPYFILE_DISABLE=1 tar -czf "$t/src/ozone-9.9.9.tar.gz" -C "$t/b" ozone-9.9.9 extra
  ensure_artifacts
  check_bin
  run print_summary
  assert_line --regexp '^bin +FAIL +unexpected top-level entries besides ozone-9.9.9: extra $'
  assert_line --regexp '^bin +FAIL +SNAPSHOT files: ozone-9.9.9/share/ozone/lib/foo-1.0-SNAPSHOT.jar$'
  assert_line --regexp '^bin +FAIL +AppleDouble ._\* files: ozone-9.9.9/._x$'
  assert_line --regexp '^bin +FAIL +Ozone jars not at version 9.9.9: ozone-dot-90919.jar ozone-old-9.9.8.jar$'
  assert_line --regexp '^bin +FAIL +missing: NOTICE.txt$'
  refute_line --regexp '^bin +PASS'
}

@test "a corrupt tarball is FAIL and tag says it was not compared, a local extraction error exits 2" {
  make_fake_rc hdds-common-9.9.9.jar
  echo 'not a tarball' > "$t/src/ozone-9.9.9.tar.gz"
  echo 'not a tarball' > "$t/src/ozone-9.9.9-src.tar.gz"
  ensure_artifacts
  check_bin
  check_tag
  run print_summary
  assert_line --regexp '^bin +FAIL +cannot extract'
  assert_line --regexp '^tag +SKIPPED +not compared: src tarball not available$'
  # a good tarball that cannot be written out, e.g. a full disk
  make_fake_rc hdds-common-9.9.9.jar
  ARTIFACTS_FETCHED="" BIN_STATE=""
  tar() { if [[ " $* " == *" -xzf "* ]]; then return 1; fi; command tar "$@"; }
  ensure_artifacts
  run check_bin
  assert_failure 2
  assert_output --partial 'is readable but could not be extracted'
}

@test "a download that is not found is missing; other HTTP errors exit 2" {
  t="${BATS_TEST_TMPDIR}"
  parse_args --source https://dist.example/rc --work-dir "$t/w" 9.9.9 0
  init_work_dir
  DL_DIR="$t/w/dl"
  mkdir -p "${DL_DIR}"
  curl() {
    local out url
    while [ $# -gt 0 ]; do
      case "$1" in -o|-w) [ "$1" = -o ] && out="$2"; shift 2 ;; -*) shift ;; *) url="$1"; shift ;; esac
    done
    case "${url}" in
      */x.ok) echo data > "${out}"; echo 200 ;;
      */x.gone) echo 'Not Found' > "${out}"; echo 404 ;;
      */x.busy) echo '<html>busy</html>' > "${out}"; echo 503 ;;
      *) return 7 ;;
    esac
  }
  fetch_file x.ok
  [ "$(cat "${DL_DIR}/x.ok")" = data ]
  run fetch_file x.gone
  assert_failure 1
  [ ! -e "${DL_DIR}/x.gone" ]
  run fetch_file x.busy
  assert_failure 2
  assert_output --partial 'HTTP 503'
  [ ! -e "${DL_DIR}/x.busy" ]
  run fetch_file x.down
  assert_failure 2
  assert_output --partial 'download failed'
}

@test "the tag is the remote RC tag, else a local RC tag, else the remote release tag" {
  t="${BATS_TEST_TMPDIR}"
  commit() {  # $1 = repo, $2 = tag; prints the commit
    echo "$2" > "$1/f"
    git -C "$1" add f
    git -C "$1" -c user.name=t -c user.email=t@t commit -q -m "$2"
    git -C "$1" tag "$2"
    git -C "$1" rev-parse HEAD
  }
  git init -q "$t/remote"
  git init -q "$t/local"
  release="$(commit "$t/remote" ozone-9.9.9)"
  remote_rc="$(commit "$t/remote" ozone-9.9.9-RC0)"
  local_rc="$(commit "$t/local" ozone-9.9.9-RC0)"
  GIT_URL="$t/remote"
  REPO_ROOT="$t/local"
  parse_args --work-dir "$t/w" 9.9.9 0
  init_work_dir
  ensure_tag
  [ "${TAG_COMMIT}" = "${remote_rc}" ]
  git -C "$t/remote" tag -d ozone-9.9.9-RC0 >/dev/null
  TAG_STATE=""
  ensure_tag
  [ "${TAG_COMMIT}" = "${local_rc}" ]
  git -C "$t/local" tag -d ozone-9.9.9-RC0 >/dev/null
  TAG_STATE=""
  ensure_tag
  [ "${TAG_COMMIT}" = "${release}" ]
  # a repo that cannot be reached is an error, not "no tag"
  GIT_URL="$t/nowhere"
  TAG_STATE=""
  run ensure_tag
  assert_failure 2
}

@test "classify files that are only in the src tarball" {
  run classify_tarball_only licenses/LICENSE-guava.txt
  assert_output LICENSE
  run classify_tarball_only hadoop-ozone/ozonefs-shaded/dependency-reduced-pom.xml
  assert_output INFO
  run classify_tarball_only pom.xml.versionsBackup
  assert_output FAIL
  run classify_tarball_only licenses/NOTICE-x.txt
  assert_output FAIL
}

@test "classify files that are in the tag but not in the src tarball" {
  run classify_tag_only .github/workflows/ci.yml
  assert_output INFO
  run classify_tag_only hadoop-ozone/recon/.gitignore
  assert_output INFO
  run classify_tag_only CLAUDE.md
  assert_output INFO
  run classify_tag_only AGENTS.md
  assert_output FAIL
  run classify_tag_only hadoop-ozone/s3gateway/pom.xml
  assert_output FAIL
  run classify_tag_only .mvn/extensions.xml
  assert_output WARNING
}

@test "a file missing from the src tarball is FAIL" {
  r="${BATS_TEST_TMPDIR}/repo"
  t="${BATS_TEST_TMPDIR}"
  mkdir -p "$r/.github" "$r/sub" "$t/s/ozone-9.9.9-src" "$t/src"
  for f in A.java B.java .github/ci.yml .gitignore sub/.gitignore; do printf 'x\n' > "$r/$f"; done
  git -C "$r" init -q
  git -C "$r" add -A
  git -C "$r" -c user.name=t -c user.email=t@t commit -q -m init
  git -C "$r" tag ozone-9.9.9-RC0
  printf 'x\n' > "$t/s/ozone-9.9.9-src/A.java"
  COPYFILE_DISABLE=1 tar -czf "$t/src/ozone-9.9.9-src.tar.gz" -C "$t/s" ozone-9.9.9-src
  GIT_URL="$r"
  parse_args --only tag --source "$t/src" --work-dir "$t/w" 9.9.9 0
  init_work_dir
  ensure_artifacts
  check_tag
  run print_summary
  assert_line --regexp '^tag +FAIL .*not in the src tarball: B.java$'
  assert_line --regexp '^tag +INFO .*3 files only in the tag'
  refute_line --regexp '^tag +PASS'
}

@test "AppleDouble files made on macOS are found in the src tarball" {
  [ "$(uname -s)" = Darwin ] || skip "needs macOS xattr and bsdtar"
  t="${BATS_TEST_TMPDIR}"
  mkdir -p "$t/s/ozone-9.9.9-src" "$t/src"
  echo '<project/>' > "$t/s/ozone-9.9.9-src/pom.xml"
  xattr -w com.example.test 1 "$t/s/ozone-9.9.9-src/pom.xml"
  tar -czf "$t/src/ozone-9.9.9-src.tar.gz" -C "$t/s" ozone-9.9.9-src
  # a repo without the tag, so the test needs no network
  git init -q --bare "$t/repo.git"
  GIT_URL="$t/repo.git"
  parse_args --only src --source "$t/src" --work-dir "$t/w" 9.9.9 0
  init_work_dir
  ensure_artifacts
  check_src
  run print_summary
  assert_line --regexp '^src +FAIL .*\._pom\.xml'
}

@test "only a single good detached signature is accepted" {
  good=$'[GNUPG:] NEWSIG\n[GNUPG:] GOODSIG ABCD Someone\n[GNUPG:] VALIDSIG F00D 2026-01-01 0 0 4 0 1 10 00 F00D'
  signature_status_ok "${good}"
  run signature_status_ok $'[GNUPG:] PLAINTEXT 62 0 \n'"${good}"
  assert_failure
  run signature_status_ok "${good}"$'\n[GNUPG:] NEWSIG\n[GNUPG:] BADSIG ABCD Someone'
  assert_failure
  run signature_status_ok "${good}"$'\n[GNUPG:] REVKEYSIG ABCD Someone'
  assert_failure
  # an expired key or signature: gpg says so instead of GOODSIG
  valid=$'\n[GNUPG:] VALIDSIG F00D 2026-01-01 0 0 4 0 1 10 00 F00D'
  run signature_status_ok $'[GNUPG:] NEWSIG\n[GNUPG:] EXPKEYSIG ABCD Someone'"${valid}"
  assert_failure
  run signature_status_ok $'[GNUPG:] NEWSIG\n[GNUPG:] EXPSIG ABCD Someone'"${valid}"
  assert_failure
  run signature_status_ok "${good}"$'\n[GNUPG:] NEWSIG\n[GNUPG:] GOODSIG ABCD Other\n[GNUPG:] VALIDSIG BEEF'
  assert_failure
}

@test "KEYS and the keyring are fresh when the work dir is reused" {
  t="${BATS_TEST_TMPDIR}"
  mkdir -p "$t/src" "$t/w"
  touch "$t/src/ozone-9.9.9-src.tar.gz"
  new_key "$t/k" ed25519
  gpg --homedir "$t/k" --batch --armor --export > "$t/KEYS"
  KEYS_URL="file://$t/KEYS"
  parse_args --only signatures --source "$t/src" --work-dir "$t/w" 9.9.9 0
  init_work_dir
  echo old > "$t/w/KEYS"
  mkdir -p "$t/w/gnupg"
  touch "$t/w/gnupg/old-keyring"
  check_signatures
  cmp "$t/KEYS" "$t/w/KEYS"
  # a key removed from KEYS must not stay trusted
  [ ! -e "$t/w/gnupg/old-keyring" ]
}

@test "an armored signed message is not a detached signature" {
  printf -- '-----BEGIN PGP MESSAGE-----\nabc\n' > "${BATS_TEST_TMPDIR}/m.asc"
  run is_detached_signature "${BATS_TEST_TMPDIR}/m.asc"
  assert_failure
  printf -- '-----BEGIN PGP SIGNATURE-----\nabc\n' > "${BATS_TEST_TMPDIR}/s.asc"
  is_detached_signature "${BATS_TEST_TMPDIR}/s.asc"
}

@test "list_binary_files finds binary files and skips text" {
  d="${BATS_TEST_TMPDIR}/tree"
  mkdir -p "$d/a"
  echo 'hello' > "$d/a/text.txt"
  printf '\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x01' > "$d/a/img.png"
  : > "$d/empty"
  run list_binary_files "$d"
  assert_output 'a/img.png'
}

make_fake_rc() {  # $1 = Ozone jar to put in the bin tarball, or empty
  t="${BATS_TEST_TMPDIR}"
  mkdir -p "$t/s/ozone-9.9.9-src/hadoop-ozone/dist/src/main/license" "$t/b/ozone-9.9.9/share/ozone/lib" "$t/src"
  if [ -n "$1" ]; then
    touch "$t/b/ozone-9.9.9/share/ozone/lib/$1"
  fi
  printf 'share/ozone/lib/zz.jar\nshare/ozone/lib/hdds-common.jar\n' \
    > "$t/s/ozone-9.9.9-src/hadoop-ozone/dist/src/main/license/jar-report.txt"
  touch "$t/b/ozone-9.9.9/share/ozone/lib/zz-1.0.jar" "$t/b/ozone-9.9.9/LICENSE.txt" "$t/b/ozone-9.9.9/NOTICE.txt"
  # without macOS metadata (._* entries)
  COPYFILE_DISABLE=1 tar -czf "$t/src/ozone-9.9.9-src.tar.gz" -C "$t/s" ozone-9.9.9-src
  COPYFILE_DISABLE=1 tar -czf "$t/src/ozone-9.9.9.tar.gz" -C "$t/b" ozone-9.9.9
  parse_args --only bin --source "$t/src" --work-dir "$t/w" 9.9.9 0
  init_work_dir
}

@test "jar_report strips versions like update-jar-report.sh" {
  d="${BATS_TEST_TMPDIR}/dist"
  mkdir -p "$d/share/ozone/lib"
  touch "$d/share/ozone/lib/guava-33.4.8-jre.jar" "$d/share/ozone/lib/hdds-common-2.3.0.jar" "$d/share/ozone/lib/jacoco-1.jar"
  run jar_report "$d"
  assert_line 'share/ozone/lib/guava-jre.jar'
  assert_line 'share/ozone/lib/hdds-common.jar'
  refute_output --partial jacoco
}

@test "--only bin on a fresh work dir extracts src; unsorted jar-report still matches" {
  make_fake_rc hdds-common-9.9.9.jar
  ensure_artifacts
  check_bin
  run print_summary
  assert_line --regexp '^bin +PASS'
}

@test "bin with no Ozone jars is FAIL" {
  make_fake_rc ""
  ensure_artifacts
  check_bin
  run print_summary
  assert_line --regexp '^bin +FAIL .*no hdds-\* or ozone-\* jars'
}

@test "same_entry compares the executable bit and symlinks by target, never follows them" {
  d="${BATS_TEST_TMPDIR}"
  mkdir -p "$d/a" "$d/b"
  echo same > "$d/a/f"
  echo same > "$d/b/f"
  same_entry "$d/a/f" "$d/b/f"
  ln -s f "$d/a/l1"
  ln -s f "$d/b/l1"
  same_entry "$d/a/l1" "$d/b/l1"
  ln -s /etc/hosts "$d/a/l2"
  ln -s f "$d/b/l2"
  run same_entry "$d/a/l2" "$d/b/l2"
  assert_failure
  ln -s f "$d/a/l3"
  echo same > "$d/b/l3"
  run same_entry "$d/a/l3" "$d/b/l3"
  assert_failure
  # a script that lost its executable bit
  chmod +x "$d/a/f"
  run same_entry "$d/a/f" "$d/b/f"
  assert_failure 1
  # cmp itself failing (it prints nothing with -s) is an execution error
  cmp() { return 2; }
  run same_entry "$d/b/f" "$d/b/f"
  assert_failure 2
  assert_output --partial 'cannot compare'
}

@test "src tarball with an extra top-level entry is FAIL" {
  t="${BATS_TEST_TMPDIR}"
  mkdir -p "$t/s/ozone-9.9.9-src" "$t/s/extra" "$t/src"
  for f in LICENSE.txt NOTICE.txt pom.xml; do echo x > "$t/s/ozone-9.9.9-src/$f"; done
  echo y > "$t/s/extra/evil.sh"
  COPYFILE_DISABLE=1 tar -czf "$t/src/ozone-9.9.9-src.tar.gz" -C "$t/s" ozone-9.9.9-src extra
  parse_args --only src --source "$t/src" --work-dir "$t/w" 9.9.9 0
  init_work_dir
  ensure_artifacts
  ensure_src
  run print_summary
  assert_line --regexp '^src +FAIL .*extra'
  check_src
  run print_summary
  refute_line --regexp '^src +PASS'
}

make_tag_repo() {  # a local git repo with tag ozone-9.9.9-RC0
  r="${BATS_TEST_TMPDIR}/repo"
  git init -q "$r"
  printf 'x\n' > "$r/A.java"
  git -C "$r" add A.java
  git -C "$r" -c user.name=t -c user.email=t@t commit -q -m init
  git -C "$r" tag ozone-9.9.9-RC0
  GIT_URL="$r"
}

@test "tag is FAIL when the src tarball shares no file with the tag" {
  make_tag_repo
  make_fake_rc hdds-common-9.9.9.jar
  ensure_artifacts
  check_tag
  run print_summary
  assert_line --regexp '^tag +FAIL .*no file in common'
  refute_line --regexp '^tag +PASS'
}

@test "src is FAIL without LICENSE.txt, NOTICE.txt and pom.xml" {
  make_fake_rc hdds-common-9.9.9.jar
  ensure_artifacts
  check_src
  run print_summary
  assert_line --regexp '^src +FAIL .*missing: LICENSE.txt NOTICE.txt pom.xml'
}

run_main_with() {  # $1 = body of check_src; runs main to the end
  t="${BATS_TEST_TMPDIR}"
  mkdir -p "$t/src"
  run bash -c "source dev-support/release/verify-rc.sh
    check_src() { $1; }
    main --only src --source '$t/src' --work-dir '$t/w' 9.9.9 0"
}

@test "main exits 0 without a FAIL and 1 with one, printing one summary" {
  run_main_with 'record src PASS fine'
  assert_success
  [ "$(grep -c '^Summary for' <<< "$output")" -eq 1 ]
  run_main_with 'record src FAIL broken'
  assert_failure 1
  [ "$(grep -c '^Summary for' <<< "$output")" -eq 1 ]
  refute_output --partial 'unexpected failure'
}

@test "die and unexpected errors exit 2, printing one summary" {
  run_main_with 'record src INFO started; die stopped'
  assert_failure 2
  [ "$(grep -c '^Summary for' <<< "$output")" -eq 1 ]
  assert_output --partial 'ERROR: stopped'
  refute_output --partial 'unexpected failure'
  run_main_with 'record src INFO started; false'
  assert_failure 2
  [ "$(grep -c '^Summary for' <<< "$output")" -eq 1 ]
  assert_output --partial 'ERROR: unexpected failure'
}

@test "a relative work dir is made absolute" {
  cd "${BATS_TEST_TMPDIR}"
  parse_args --work-dir rel/w 9.9.9 0
  init_work_dir
  [ "${WORK_DIR}" = "$(cd "${BATS_TEST_TMPDIR}/rel/w" && pwd)" ]
}

@test "main runs all checks: a good RC exits 0, one more byte in a tarball exits 1" {
  lic=hadoop-ozone/dist/src/main/license
  make_tag_and_src LICENSE.txt NOTICE.txt pom.xml "$lic/jar-report.txt"
  echo share/ozone/lib/hdds-common.jar > "$r/$lic/jar-report.txt"
  cp "$r/$lic/jar-report.txt" "$t/s/ozone-9.9.9-src/$lic/"
  git -C "$r" -c user.name=t -c user.email=t@t commit -q -am report
  git -C "$r" tag -f ozone-9.9.9-RC0 >/dev/null
  b="$t/b/ozone-9.9.9"
  mkdir -p "$b/share/ozone/lib"
  touch "$b/LICENSE.txt" "$b/NOTICE.txt" "$b/share/ozone/lib/hdds-common-9.9.9.jar"
  COPYFILE_DISABLE=1 tar -czf "$t/src/ozone-9.9.9-src.tar.gz" -C "$t/s" ozone-9.9.9-src
  COPYFILE_DISABLE=1 tar -czf "$t/src/ozone-9.9.9.tar.gz" -C "$t/b" ozone-9.9.9
  make_signed_rc ed25519
  run_all() {
    run bash -c "source dev-support/release/verify-rc.sh
      KEYS_URL='file://$t/KEYS'
      main --source '$t/src' --work-dir '$t/w' 9.9.9 0"
  }
  export VERIFY_RC_GIT_URL="$r"
  run_all
  assert_success
  for c in files signatures checksums src tag bin; do
    assert_line --regexp "^$c +PASS"
  done
  refute_line --regexp '^[a-z]+ +(FAIL|WARNING|SKIPPED) '
  printf x >> "$t/src/ozone-9.9.9.tar.gz"
  run_all
  assert_failure 1
  assert_line --regexp '^signatures +FAIL +bad, unknown, expired or revoked signature: ozone-9.9.9.tar.gz$'
  assert_line --regexp '^checksums +FAIL +ozone-9.9.9.tar.gz: SHA512 does not match'
}
