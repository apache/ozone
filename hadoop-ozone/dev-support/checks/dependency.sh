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

set -euo pipefail

DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
cd "$DIR/../../.." || exit 1

REPORT_DIR=${OUTPUT_DIR:-"$DIR/../../../target/dependency"}
mkdir -p "$REPORT_DIR"
REPORT_FILE="$REPORT_DIR/summary.txt"

# Share OUTPUT_DIR with license.sh, or set LICENSE_REPORT_DIR to read from
# a different directory while keeping OUTPUT_DIR for the dependency report.
license_dir=${LICENSE_REPORT_DIR:-${OUTPUT_DIR:-target/license}}
if [[ "$REPORT_DIR" -ef "$license_dir" ]]; then
  REPORT_FILE="$REPORT_DIR/dependency-summary.txt"
fi

third_party="$license_dir/THIRD-PARTY.txt"
if [[ ! -f "$third_party" || -e "$third_party.invalid" ]]; then
  echo "Missing or invalid $third_party. Run hadoop-ozone/dev-support/checks/license.sh first." | tee "$REPORT_FILE" >&2
  exit 1
fi

python3 dev-support/ci/dependency.py "$third_party" 2>&1 | tee "$REPORT_FILE"
