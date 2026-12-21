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
  (cd "$d" && shasum -a 512 ozone-9.9.9-src.tar.gz > ozone-9.9.9-src.tar.gz.sha512 \
    && shasum -a 512 ozone-9.9.9-src.tar.gz > ozone-9.9.9.tar.gz.sha512)
  parse_args --only checksums --source "$d" --work-dir "${BATS_TEST_TMPDIR}/w" 9.9.9 0
  init_work_dir
  ensure_artifacts
  check_checksums
  run print_summary
  assert_line --regexp '^checksums +FAIL .*ozone-9.9.9.tar.gz'
  assert_line --regexp '^checksums +PASS .*ozone-9.9.9-src.tar.gz'
}
