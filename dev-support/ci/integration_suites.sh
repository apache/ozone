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

# Longest ones first, since only a limited number of splits run at a time
SLOW="
om
hdds
client
flaky
snapshot
"

# output test suites without test- prefix
ALL=$(grep -o '<id>test-[^<]\+' pom.xml \
  | sort -u | cut -f2 -d'-')
FIRST=$(echo "${SLOW}" | grep -Fx -f <(echo "${ALL}") || true)
REST=$(echo "${ALL}" | grep -Fxv -f <(echo "${FIRST}"))
SUITES="${FIRST} ${REST}"

initialization::ga_output suites \
    "$(initialization::parameters_to_json ${SUITES})"
