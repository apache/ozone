#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# shellcheck source=dev-support/ci/lib/_script_init.sh
. dev-support/ci/lib/_script_init.sh

# Longest suites first, since only a limited number of splits run at a time
SLOW_SUITES="
xcompat/test-new.sh
upgrade/test.sh
ozone/test.sh
ozonesecure/test-ec.sh
ozonesecure-ha/test-s3a.sh
ozonesecure/test.sh
"

cd hadoop-ozone/dist/src/main/compose
ALL_SUITES=$(find . -mindepth 2 -maxdepth 2 -name 'test*.sh' | cut -c3- \
  | grep -Fv -e 'testlib.sh' -e 'test-failures' \
  | sort)
FIRST=$(echo "${SLOW_SUITES}" | grep -Fx -f <(echo "${ALL_SUITES}") || true)
SUITES=$(echo "${ALL_SUITES}" | grep -Fxv -f <(echo "${FIRST}"))
SUITES="${FIRST} ${SUITES}"
# newer versions take longer
VERSIONS=$(grep '^old_versions=' xcompat/init.sh \
  | cut -f2 -d'"' | tr ' ' '\n' | sort -rV)

initialization::ga_output suites \
    "$(initialization::parameters_to_json ${SUITES})"
initialization::ga_output versions \
    "$(initialization::parameters_to_json ${VERSIONS})"
