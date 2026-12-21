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
  run check_enabled build
  assert_failure
}

@test "size is off without --previous" {
  parse_args 2.3.0 0
  run check_enabled size
  assert_failure
  parse_args --previous 2.2.2 2.3.0 0
  check_enabled size
}

@test "exit_status is 1 only when a FAIL is recorded" {
  record a PASS ok
  record b WARNING short key
  record c SKIPPED no docker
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

@test "work dir for another RC is refused" {
  parse_args --work-dir "${BATS_TEST_TMPDIR}/w" 2.3.0 0
  init_work_dir
  run bash -c "source dev-support/release/verify-rc.sh; parse_args --work-dir '${BATS_TEST_TMPDIR}/w' 2.3.0 1; init_work_dir"
  assert_failure 2
}

@test "artifact names for a version" {
  run artifact_names 2.2.2
  assert_line --index 0 'ozone-2.2.2-src.tar.gz'
  assert_line --index 1 'ozone-2.2.2.tar.gz'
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
}

@test "a .sha512 that names another file is FAIL" {
  d="${BATS_TEST_TMPDIR}/src"
  mkdir -p "$d"
  for f in ozone-9.9.9-src.tar.gz ozone-9.9.9.tar.gz; do
    echo "$f" > "$d/$f"
  done
  sum="$(sha512_hex "$d/ozone-9.9.9-src.tar.gz")"
  echo "${sum}  ozone-9.9.9-src.tar.gz" > "$d/ozone-9.9.9-src.tar.gz.sha512"
  echo "${sum}  ozone-9.9.9-src.tar.gz" > "$d/ozone-9.9.9.tar.gz.sha512"
  parse_args --only checksums --source "$d" --work-dir "${BATS_TEST_TMPDIR}/w" 9.9.9 0
  init_work_dir
  ensure_artifacts
  check_checksums
  run print_summary
  assert_line --regexp '^checksums +FAIL .*ozone-9.9.9.tar.gz'
  assert_line --regexp '^checksums +PASS .*ozone-9.9.9-src.tar.gz'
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

@test "AppleDouble files made on macOS are found in the src tarball" {
  [ "$(uname -s)" = Darwin ] || skip "needs macOS xattr and bsdtar"
  t="${BATS_TEST_TMPDIR}"
  mkdir -p "$t/s/ozone-9.9.9-src" "$t/src"
  echo '<project/>' > "$t/s/ozone-9.9.9-src/pom.xml"
  xattr -w com.example.test 1 "$t/s/ozone-9.9.9-src/pom.xml"
  tar -czf "$t/src/ozone-9.9.9-src.tar.gz" -C "$t/s" ozone-9.9.9-src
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
  run signature_status_ok "${good}"$'\n[GNUPG:] NEWSIG\n[GNUPG:] GOODSIG ABCD Other\n[GNUPG:] VALIDSIG BEEF'
  assert_failure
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
  touch "$t/b/ozone-9.9.9/share/ozone/lib/zz-1.0.jar"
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

@test "version_le compares dotted versions and rejects empty input" {
  version_le 2.32 2.34
  version_le 3.4.14 3.4.29
  run version_le 2.35 2.34
  assert_failure 1
  run version_le 3.4.30 3.4.29
  assert_failure 1
  run version_le "" 2.34
  assert_failure 2
}

@test "runtime is SKIPPED without a Linux runner, before downloading anything" {
  export VERIFY_RC_RUNNER=none
  parse_args --only runtime --work-dir "${BATS_TEST_TMPDIR}/w" 9.9.9 0
  init_work_dir
  check_runtime
  run print_summary
  assert_line --regexp '^runtime +SKIPPED'
  run exit_status
  assert_output 0
  [ ! -e "${BATS_TEST_TMPDIR}/w/dl" ]
}

@test "parse_ozone_version reads version, release name and commit" {
  f="${BATS_TEST_TMPDIR}/version.txt"
  printf 'log4j:ERROR x\n   :..\n\n2.2.2(Katmai)\n\nSource code repository Unknown -r 01e1be11f064b770dec1c0452f3e669e1125563f\nUsing HDDS 2.2.2\nSource code repository Unknown -r 1111111111111111111111111111111111111111\n' > "$f"
  run parse_ozone_version "$f"
  assert_output '2.2.2|Katmai|01e1be11f064b770dec1c0452f3e669e1125563f'
}

@test "native_value reads one library from checknative output" {
  f="${BATS_TEST_TMPDIR}/checknative.txt"
  printf 'Native library checking:\n     hadoop:  false  \n      ISA-L:  false  hadoop native library cannot be loaded.\nrocks-tools:  true   libozone_rocksdb_tools.so\n' > "$f"
  run native_value "$f" rocks-tools
  assert_output true
  run native_value "$f" hadoop
  assert_output false
  run native_value "$f" OpenSSL
  assert_output ''
}

@test "same_entry compares symlinks by target, never follows them" {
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
}

@test "src tarball with an extra top-level entry is FAIL" {
  t="${BATS_TEST_TMPDIR}"
  mkdir -p "$t/s/ozone-9.9.9-src" "$t/s/extra" "$t/src"
  echo x > "$t/s/ozone-9.9.9-src/README.md"
  echo y > "$t/s/extra/evil.sh"
  COPYFILE_DISABLE=1 tar -czf "$t/src/ozone-9.9.9-src.tar.gz" -C "$t/s" ozone-9.9.9-src extra
  parse_args --only src --source "$t/src" --work-dir "$t/w" 9.9.9 0
  init_work_dir
  ensure_artifacts
  ensure_src
  run print_summary
  assert_line --regexp '^src +FAIL .*extra'
}

@test "work dir stamp includes the git URL" {
  parse_args --work-dir "${BATS_TEST_TMPDIR}/w" 2.3.0 0
  init_work_dir
  run bash -c "source dev-support/release/verify-rc.sh; GIT_URL=https://example.invalid/x.git; parse_args --work-dir '${BATS_TEST_TMPDIR}/w' 2.3.0 0; init_work_dir"
  assert_failure 2
}

@test "network errors are recognized and the resume module extracted" {
  f="${BATS_TEST_TMPDIR}/build.log"
  printf '[ERROR] Failed ... Could not transfer artifact x:y:pom:1 from/to central\n[ERROR]   mvn <args> -rf :ozone-recon\n' > "$f"
  is_network_error "$f"
  run resume_module "$f"
  assert_output ':ozone-recon'
}

@test "a compile error is not a network error" {
  f="${BATS_TEST_TMPDIR}/build.log"
  printf '[ERROR] COMPILATION ERROR\n' > "$f"
  run is_network_error "$f"
  assert_failure
  run resume_module "$f"
  assert_output ''
}

@test "build is SKIPPED without a Linux runner, before downloading anything" {
  export VERIFY_RC_RUNNER=none
  parse_args --only build --work-dir "${BATS_TEST_TMPDIR}/w" 9.9.9 0
  init_work_dir
  check_build
  run print_summary
  assert_line --regexp '^build +SKIPPED'
  [ ! -e "${BATS_TEST_TMPDIR}/w/dl" ]
}

@test "a top-level entry with a newline in its name is still found" {
  d="${BATS_TEST_TMPDIR}/top"
  mkdir -p "$d/ozone-9.9.9-src" "$d/ozone-9.9.9-src"$'\n'"ozone-9.9.9-src"
  check_top_level "$d" ozone-9.9.9-src src
  run print_summary
  assert_line --regexp '^src +FAIL'
}

@test "size compares with the previous release and is only INFO" {
  make_fake_rc hdds-common-9.9.9.jar
  p="${BATS_TEST_TMPDIR}/prev"
  mkdir -p "$p/ozone-9.9.8/share/ozone/lib" "$p/9.9.8"
  head -c 5000 /dev/urandom > "$p/ozone-9.9.8/share/ozone/lib/big.jar"
  COPYFILE_DISABLE=1 tar -czf "$p/9.9.8/ozone-9.9.8.tar.gz" -C "$p" ozone-9.9.8
  cp "${BATS_TEST_TMPDIR}/src/ozone-9.9.9-src.tar.gz" "$p/9.9.8/ozone-9.9.8-src.tar.gz"
  PREVIOUS_URL="$p/"
  PREVIOUS=9.9.8
  check_size
  run print_summary
  assert_line --regexp '^size +INFO .*KB vs 9.9.8'
  refute_line --regexp '^size +(PASS|WARNING|FAIL)'
}

@test "size handles a directory that only one release has" {
  make_fake_rc hdds-common-9.9.9.jar
  p="${BATS_TEST_TMPDIR}/prev"
  mkdir -p "$p/ozone-9.9.8/share/ozone/lib" "$p/ozone-9.9.8/docs" "$p/9.9.8"
  echo doc > "$p/ozone-9.9.8/docs/index.html"
  COPYFILE_DISABLE=1 tar -czf "$p/9.9.8/ozone-9.9.8.tar.gz" -C "$p" ozone-9.9.8
  cp "${BATS_TEST_TMPDIR}/src/ozone-9.9.9-src.tar.gz" "$p/9.9.8/ozone-9.9.8-src.tar.gz"
  PREVIOUS_URL="$p/"
  PREVIOUS=9.9.8
  run bash -c "source dev-support/release/verify-rc.sh; set -euo pipefail
    parse_args --only size --previous 9.9.8 --source '${BATS_TEST_TMPDIR}/src' --work-dir '${BATS_TEST_TMPDIR}/w' 9.9.9 0
    PREVIOUS_URL='$p/'; init_work_dir; check_size; print_summary"
  assert_success
  assert_line --regexp '^size +INFO'
  run grep -E '^docs \(KB\) +[0-9]+ +0 ' "${BATS_TEST_TMPDIR}/w/size.txt"
  assert_success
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

@test "a directory without read permission in the src tarball does not stop the checks" {
  t="${BATS_TEST_TMPDIR}"
  mkdir -p "$t/src"
  python3 -I - "$t/src/ozone-9.9.9-src.tar.gz" <<'PY'
import io, sys, tarfile
with tarfile.open(sys.argv[1], "w:gz") as tf:
    for name, mode in (("ozone-9.9.9-src", 0o755), ("ozone-9.9.9-src/locked", 0o000)):
        ti = tarfile.TarInfo(name); ti.type = tarfile.DIRTYPE; ti.mode = mode; tf.addfile(ti)
    data = b"x\n"; ti = tarfile.TarInfo("ozone-9.9.9-src/locked/f.txt"); ti.size = len(data)
    tf.addfile(ti, io.BytesIO(data))
PY
  run bash -c "source dev-support/release/verify-rc.sh; set -euo pipefail
    parse_args --only src --source '$t/src' --work-dir '$t/w' 9.9.9 0; init_work_dir
    ensure_artifacts; check_src; print_summary"
  assert_success
  assert_line --regexp '^src +FAIL .*missing: LICENSE.txt'
}

@test "an unexpected error still prints the summary and exits 2" {
  t="${BATS_TEST_TMPDIR}"
  mkdir -p "$t/src"
  run bash -c "source dev-support/release/verify-rc.sh
    check_src() { record src INFO started; false; }
    set -euo pipefail
    main --only src --source '$t/src' --work-dir '$t/w' 9.9.9 0"
  assert_failure 2
  assert_line --regexp '^src +INFO +started'
  assert_output --partial 'ERROR: unexpected failure'
}

@test "build output is reused only after a successful build" {
  export VERIFY_RC_RUNNER=host
  make_fake_rc hdds-common-9.9.9.jar
  ensure_artifacts
  w="${BATS_TEST_TMPDIR}/w"
  mkdir -p "$w/build/ozone-9.9.9-src/hadoop-ozone/dist/target"
  touch "$w/build/ozone-9.9.9-src/hadoop-ozone/dist/target/ozone-9.9.9.tar.gz" "$w/rat-done" "$w/rat-report.txt"
  echo 1 > "$w/rat-count"
  run_linux() { return 1; }
  check_build
  run print_summary
  refute_line --regexp '^build +PASS'
  touch "$w/build-done"
  RESULT_CHECK=(); RESULT_STATUS=(); RESULT_MSG=()
  check_build
  run print_summary
  assert_line --regexp '^build +PASS .*reusing'
}

@test "runtime and build do not run RC code after a signature FAIL" {
  export VERIFY_RC_RUNNER=host
  parse_args --work-dir "${BATS_TEST_TMPDIR}/w" 9.9.9 0
  init_work_dir
  record signatures FAIL "bad signature"
  ensure_bin() { echo "ensure_bin called" >&2; return 1; }
  ensure_artifacts() { echo "ensure_artifacts called" >&2; return 1; }
  run check_runtime
  refute_output --partial called
  run check_build
  refute_output --partial called
  check_runtime
  check_build
  run print_summary
  assert_line --regexp '^runtime +SKIPPED .*signatures or checksums'
  assert_line --regexp '^build +SKIPPED .*signatures or checksums'
}

@test "parse_ratis_and_repo reads the Ratis version and source repository" {
  f="${BATS_TEST_TMPDIR}/version.txt"
  printf '2.3.0(Kenai Fjords)\n\nSource code repository https://github.com/apache/ozone.git -r d558\nWith Apache Ratis: 3.3.1 from 379c\n\nUsing HDDS 2.3.0\nSource code repository https://github.com/other/ozone.git -r d558\n' > "$f"
  run parse_ratis_and_repo "$f"
  assert_output '3.3.1|https://github.com/apache/ozone.git'
}

@test "Ratis SNAPSHOT or a fork repository is FAIL, an unknown repository is WARNING" {
  parse_args 2.3.0 0
  check_version_details '3.3.1|https://github.com/apache/ozone.git'
  check_version_details '3.4.0-SNAPSHOT|https://github.com/someone/ozone.git'
  check_version_details '3.3.1|Unknown'
  run print_summary
  assert_line --regexp '^runtime +PASS .*Ratis 3.3.1'
  assert_line --regexp '^runtime +PASS .*repository https://github.com/apache/ozone.git'
  assert_line --regexp '^runtime +FAIL .*Ratis 3.4.0-SNAPSHOT'
  assert_line --regexp '^runtime +FAIL .*repository https://github.com/someone/ozone.git is not apache/ozone'
  assert_line --regexp '^runtime +WARNING .*repository Unknown'
}

run_main_with() {  # $1 = body of check_src; runs main to the end
  t="${BATS_TEST_TMPDIR}"
  mkdir -p "$t/src"
  run bash -c "source dev-support/release/verify-rc.sh
    check_src() { $1; }
    set -euo pipefail
    main --only src --source '$t/src' --work-dir '$t/w' 9.9.9 0"
}

@test "main exits 0 with one summary when nothing FAILs" {
  run_main_with 'record src PASS fine'
  assert_success
  [ "$(grep -c '^Summary for' <<< "$output")" -eq 1 ]
  refute_output --partial 'unexpected failure'
}

@test "main exits 1 with one summary when a check FAILs" {
  run_main_with 'record src FAIL broken'
  assert_failure 1
  [ "$(grep -c '^Summary for' <<< "$output")" -eq 1 ]
  refute_output --partial 'unexpected failure'
}

@test "die prints one summary and no unexpected failure" {
  run_main_with 'record src INFO started; die stopped'
  assert_failure 2
  [ "$(grep -c '^Summary for' <<< "$output")" -eq 1 ]
  assert_output --partial 'ERROR: stopped'
  refute_output --partial 'unexpected failure'
}

@test "an error while creating the work dir exits 2" {
  run bash -c "source dev-support/release/verify-rc.sh; set -euo pipefail
    main --only src --work-dir /dev/null/x 9.9.9 0"
  assert_failure 2
}

@test "a successful build writes the marker; a new build removes an old one" {
  export VERIFY_RC_RUNNER=host
  make_fake_rc hdds-common-9.9.9.jar
  ensure_artifacts
  w="${BATS_TEST_TMPDIR}/w"
  dist="$w/build/ozone-9.9.9-src/hadoop-ozone/dist/target/ozone-9.9.9.tar.gz"
  touch "$w/rat-done" "$w/rat-report.txt"
  echo 1 > "$w/rat-count"
  run_linux() { case "$3" in *install*) mkdir -p "$(dirname "$dist")"; touch "$dist" ;; esac; }
  check_build
  [ -f "$w/build-done" ]
  rm -f "$dist"
  run_linux() { [ ! -e "$w/build-done" ] || echo "stale marker" >&2; case "$3" in *install*) mkdir -p "$(dirname "$dist")"; touch "$dist" ;; esac; return 1; }
  run check_build
  refute_output --partial 'stale marker'
  [ ! -e "$w/build-done" ]
}

@test "the resume command creates the marker only after Maven succeeds" {
  export VERIFY_RC_RUNNER=host
  parse_args --work-dir "${BATS_TEST_TMPDIR}/w x" 9.9.9 0
  init_work_dir
  run manual_mvn_command install -rf :ozone-recon
  assert_output --regexp 'mvn .*install -rf :ozone-recon && touch .*w\\ x/build-done$'
  export VERIFY_RC_RUNNER=docker
  run manual_mvn_command install
  assert_output --regexp "bash -c 'mvn .* install && touch /work/build-done'$"
}

@test "runtime and build do not run RC code after a checksum FAIL" {
  export VERIFY_RC_RUNNER=host
  parse_args --work-dir "${BATS_TEST_TMPDIR}/w" 9.9.9 0
  init_work_dir
  record checksums FAIL "bad checksum"
  check_runtime
  check_build
  run print_summary
  assert_line --regexp '^runtime +SKIPPED'
  assert_line --regexp '^build +SKIPPED'
}

@test "repository check accepts only apache/ozone" {
  parse_args 2.3.0 0
  local repo
  for repo in https://github.com/apache/ozone.git http://github.com/apache/ozone https://github.com/apache/ozone/ \
      git@github.com:apache/ozone.git ssh://git@github.com/apache/ozone.git https://github.com/Apache/Ozone.git \
      https://gitbox.apache.org/repos/asf/ozone.git https://user@github.com/apache/ozone.git; do
    RESULT_CHECK=(); RESULT_STATUS=(); RESULT_MSG=()
    check_version_details "3.3.1|${repo}"
    [ "${RESULT_STATUS[1]}" = PASS ] || { echo "not PASS: ${repo}"; return 1; }
  done
  for repo in https://github.com/apache/ozone-site.git https://github.com/apache/ozonefoo https://github.com/me/apache/ozone \
      https://evilgithub.com/apache/ozone.git https://example.com/github.com/apache/ozone.git \
      xhttps://github.com/apache/ozone 'https://e.com/?u=https://github.com/apache/ozone'; do
    RESULT_CHECK=(); RESULT_STATUS=(); RESULT_MSG=()
    check_version_details "3.3.1|${repo}"
    [ "${RESULT_STATUS[1]}" = FAIL ] || { echo "not FAIL: ${repo}"; return 1; }
  done
}

@test "a missing Ratis version is FAIL; Ratis is reported even when the repository is unknown" {
  parse_args 2.3.0 0
  check_version_details '|https://github.com/apache/ozone.git'
  check_version_details '3.2.1|Unknown'
  run print_summary
  assert_line --regexp '^runtime +FAIL .*Ratis unknown'
  assert_line --regexp '^runtime +PASS .*Ratis 3.2.1'
}

@test "on the host, RC code sees paths without spaces" {
  export VERIFY_RC_RUNNER=host
  ro="${BATS_TEST_TMPDIR}/r o"
  rw="${BATS_TEST_TMPDIR}/r w"
  mkdir -p "$ro" "$rw"
  echo marker > "$ro/file"
  run_linux "$ro" "$rw" 'case "$REL$WORK" in *" "*) exit 3 ;; esac; cat "$REL/file" > "$WORK/out"'
  [ "$(cat "$rw/out")" = marker ]
}

@test "a relative work dir is made absolute" {
  cd "${BATS_TEST_TMPDIR}"
  parse_args --work-dir rel/w 9.9.9 0
  init_work_dir
  [ "${WORK_DIR}" = "$(cd "${BATS_TEST_TMPDIR}/rel/w" && pwd)" ]
}

@test "on the host, run_linux returns the script's exit code and leaves no links behind" {
  export VERIFY_RC_RUNNER=host
  before="$(ls -d /tmp/verify-rc-links.* 2>/dev/null | wc -l)"
  mkdir -p "${BATS_TEST_TMPDIR}/rw"
  run run_linux "" "${BATS_TEST_TMPDIR}/rw" 'exit 7'
  assert_failure 7
  [ "$(ls -d /tmp/verify-rc-links.* 2>/dev/null | wc -l)" = "${before}" ]
}

@test "on the host, run_linux fails if it cannot make the links" {
  export VERIFY_RC_RUNNER=host
  mkdir -p "${BATS_TEST_TMPDIR}/rw"
  mktemp() { return 1; }
  run run_linux "" "${BATS_TEST_TMPDIR}/rw" 'echo "ran with WORK=$WORK"'
  assert_failure
  refute_output --partial 'ran with' 
}

@test "cleanup removes links left by an interrupted run" {
  LINKS_DIR="$(command mktemp -d /tmp/verify-rc-links.XXXXXX)"
  FINISHED=1
  cleanup
  [ ! -e "${LINKS_DIR}" ]
}

@test "the runtime script sets OZONE_HOME" {
  grep -q 'export OZONE_HOME="$REL"' dev-support/release/verify-rc.sh
}
