#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to you under the Apache License, Version 2.0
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

CHECK=bin-license
REPORT_DIR=${OUTPUT_DIR:-"$(pwd -P)/target/${CHECK}"}
mkdir -p "$REPORT_DIR"
REPORT_FILE="$REPORT_DIR/summary.txt"

if [[ $# -gt 1 ]]; then
  echo "Usage: $0 [distribution-directory]" | tee "$REPORT_FILE" >&2
  exit 1
fi

DIST_DIR="${1:-}"
if [[ -z "$DIST_DIR" ]]; then
  DIST_ROOT=hadoop-ozone/dist/target
  mapfile -t DIST_DIRS < <(find "$DIST_ROOT" -mindepth 1 -maxdepth 1 -type d -name 'ozone-[0-9]*' | sort)
  if [[ ${#DIST_DIRS[@]} -ne 1 ]]; then
    echo "Expected exactly one Ozone distribution under $DIST_ROOT; found ${#DIST_DIRS[@]}." | tee "$REPORT_FILE" >&2
    printf '  %s\n' "${DIST_DIRS[@]}" | sed '/^  $/d' | tee -a "$REPORT_FILE" >&2
    exit 1
  fi
  DIST_DIR="${DIST_DIRS[0]}"
fi

LICENSE_FILE="$DIST_DIR/LICENSE.txt"
JAR_DIR="$DIST_DIR/share/ozone/lib"
if [[ ! -f "$LICENSE_FILE" || ! -d "$JAR_DIR" ]]; then
  echo "Expected LICENSE.txt and share/ozone/lib under Ozone distribution: $DIST_DIR" | tee "$REPORT_FILE" >&2
  exit 1
fi

INDEX_PATH="${OZONE_JAR_INDEX:-}"
if [[ -z "$INDEX_PATH" ]]; then
  for candidate in "$DIST_DIR.jar-index.json" "$(pwd -P)/$(basename "$DIST_DIR").jar-index.json"; do
    if [[ -f "$candidate" ]]; then
      if [[ -n "$INDEX_PATH" ]]; then
        echo "More than one JAR identity index found; set OZONE_JAR_INDEX explicitly." | tee "$REPORT_FILE" >&2
        exit 1
      fi
      INDEX_PATH="$candidate"
    fi
  done
fi

HELPER="$DIR/bin-license.py"
if [[ -z "$INDEX_PATH" ]]; then
  MAVEN_REPO_LOCAL="${MAVEN_REPO_LOCAL:-$HOME/.m2/repository}"
  INDEX_PATH="$REPORT_DIR/$(basename "$DIST_DIR").jar-index.json"
  if ! python3 "$HELPER" index --distribution "$DIST_DIR" \
    --repository "$MAVEN_REPO_LOCAL" --reactor-root "$(pwd -P)" \
    --output "$INDEX_PATH" 2>&1 | tee "$REPORT_FILE"; then
    exit 1
  fi
fi

if ! python3 "$HELPER" check --distribution "$DIST_DIR" \
  --index "$INDEX_PATH" --report "$REPORT_FILE"; then
  exit 1
fi
