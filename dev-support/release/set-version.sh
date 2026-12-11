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

# Sets the project version, and the release name if given.
# Examples:
#   set-version.sh 2.4.0-SNAPSHOT "<National Park>"   (master, next development version)
#   set-version.sh 2.3.0                              (release branch)
# Leaves the changes uncommitted for review.

set -euo pipefail

if [[ $# -lt 1 ]] || [[ $# -gt 2 ]]; then
  echo "Usage: $0 <version> [<release name>]" >&2
  exit 1
fi

version="$1"
release_name="${2:-}"

version_pattern='^[0-9]+\.[0-9]+\.[0-9]+(-SNAPSHOT)?$'
if [[ ! "${version}" =~ ${version_pattern} ]]; then
  echo "Invalid version: ${version}, expected for example 2.4.0 or 2.4.0-SNAPSHOT" >&2
  exit 1
fi

DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
cd "${DIR}/../.."

changes="$(git status --porcelain --untracked-files=no)"
if [[ -n "${changes}" ]]; then
  echo "Commit or stash local changes first" >&2
  exit 1
fi

backups="$(git ls-files --others '*pom.xml.versionsBackup')"
if [[ -n "${backups}" ]]; then
  echo "Remove leftover backup files first:" >&2
  echo "${backups}" >&2
  exit 1
fi

discard_hint() {
  echo 'Run "git checkout -- :/" to discard the changes made so far.' >&2
}
trap discard_hint ERR

echo "Running Maven to set version ${version}"
./mvnw -B -q versions:set -DgenerateBackupPoms=false -DnewVersion="${version}"
./mvnw -B -q versions:set-property -DgenerateBackupPoms=false -Dproperty=ozone.version -DnewVersion="${version}"
if [[ -n "${release_name}" ]]; then
  ./mvnw -B -q versions:set-property -DgenerateBackupPoms=false -Dproperty=ozone.release -DnewVersion="${release_name}"
fi

unexpected="$(git diff --name-only | grep -v '\(^\|/\)pom\.xml$' || true)"
if [[ -n "${unexpected}" ]]; then
  echo "Unexpected changes:" >&2
  echo "${unexpected}" >&2
  discard_hint
  exit 1
fi

git diff --stat | tail -1
echo "ozone.version: $(sed -n 's:.*<ozone.version>\(.*\)</ozone.version>.*:\1:p' pom.xml)"
echo "ozone.release: $(sed -n 's:.*<ozone.release>\(.*\)</ozone.release>.*:\1:p' pom.xml)"
