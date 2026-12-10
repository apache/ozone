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

# Updates the proto.lock files before a release branch is created.
# Needs protolock v0.17.0 or later (https://github.com/nilslice/protolock), set PROTOLOCK if it is not on the PATH.
# The protolock bundled in the proto-backwards-compatibility plugin is older, and would rewrite the whole files.
# Leaves the changes uncommitted for review.

set -euo pipefail

DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"

PROTOLOCK="${PROTOLOCK:-protolock}"
if [[ "${PROTOLOCK}" == */* ]] && [[ "${PROTOLOCK}" != /* ]]; then
  PROTOLOCK="${PWD}/${PROTOLOCK}"
fi
if ! command -v "${PROTOLOCK}" > /dev/null; then
  echo "protolock not found, install it from https://github.com/nilslice/protolock/releases or set PROTOLOCK" >&2
  exit 1
fi

cd "${DIR}/../.."

changes="$(git status --porcelain --untracked-files=no)"
if [[ -n "${changes}" ]]; then
  echo "Commit or stash local changes first" >&2
  exit 1
fi

discard_hint() {
  echo 'Run "git checkout -- :/" to discard the changes made so far.' >&2
}
trap discard_hint ERR

count_required() {
  { git grep -h -c '"required"' -- '*/proto.lock' || true; } | awk '{ s += $1 } END { print s + 0 }'
}
required_before="$(count_required)"

locks="$(git ls-files '*/proto.lock')"
for lock in ${locks}; do
  lockdir="$(dirname "${lock}")"
  protoroot="${lockdir}/../proto"
  echo "Updating ${lock}"
  "${PROTOLOCK}" status --lockdir="${lockdir}" --protoroot="${protoroot}"
  "${PROTOLOCK}" commit --lockdir="${lockdir}" --protoroot="${protoroot}"
done

# Old protolock versions omit "required", so they would silently rewrite every field.
if [[ "${required_before}" -gt 0 ]] && [[ "$(count_required)" -eq 0 ]]; then
  echo "protolock dropped all \"required\" fields, use v0.17.0 or later" >&2
  discard_hint
  exit 1
fi

unexpected="$(git diff --name-only | grep -v '/proto\.lock$' || true)"
if [[ -n "${unexpected}" ]]; then
  echo "Unexpected changes:" >&2
  echo "${unexpected}" >&2
  discard_hint
  exit 1
fi

git diff --stat
