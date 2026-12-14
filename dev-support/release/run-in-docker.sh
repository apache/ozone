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

# Runs a command (default: bash) in the release build container, as the host
# user, with the current directory mounted at /ozone and ~/.m2 shared with the
# host. Run it from the root of the Ozone source tree being released, which
# may be any release branch.
#
# The container always runs as linux/amd64, so native libraries are built
# for x86-64 even on an arm64 host.
#
# Signing: if CODESIGNINGKEY is set, its public key is imported in the
# container and signing goes through the host's gpg-agent, so the private key
# stays on the host. The passphrase is asked by the host's pinentry.
# - The pinentry must not need a terminal, for example pinentry-mac on macOS.
#   A terminal pinentry fails with "Inappropriate ioctl for device".
# - Do not pass -B (batch mode) to Maven, set interactiveMode to false in
#   settings.xml, or set a passphrase (for example MAVEN_GPG_PASSPHRASE): the
#   gpg plugin then sets a pinentry mode, which the agent refuses ("Forbidden").
# - "gpg: problem with fast path key listing: Forbidden - ignored" is harmless.
# - While the container runs, it can sign with any key the agent holds, without
#   asking again if the passphrase is cached. Exit the container when done.
#
# VERSION, RC and CODESIGNINGKEY are passed to the container if set.

set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
IMAGE="${OZONE_RELEASE_IMAGE:-ozone-release-build}"
PLATFORM=linux/amd64
CONTAINER_HOME=/home/ozone

if [[ ! -f pom.xml ]] || [[ ! -d hadoop-ozone ]]; then
  echo "Run from the root of the Ozone source tree." >&2
  exit 1
fi

# In a worktree .git is a file pointing outside the mount, and a --shared clone
# reads objects from outside it: git fails in the container, and the build
# records revision "Unknown".
if [[ ! -d .git ]] || [[ -s .git/objects/info/alternates ]]; then
  echo "Run from a full git clone, not a worktree or a --shared clone." >&2
  exit 1
fi

if [[ $# -eq 0 ]]; then
  set -- bash
fi

echo "Source: $(git describe --tags --always --dirty) on branch $(git rev-parse --abbrev-ref HEAD)" >&2
if [[ -n "$(git status --porcelain)" ]]; then
  echo "WARNING: the source tree has uncommitted or untracked files." >&2
fi

echo "Building image ${IMAGE} (the first build takes a while)" >&2
build_log="$(mktemp)"
if ! docker build --load --platform "${PLATFORM}" \
    --build-arg "USER_ID=$(id -u)" --build-arg "GROUP_ID=$(id -g)" \
    -t "${IMAGE}" "${DIR}" > "${build_log}" 2>&1; then
  cat "${build_log}" >&2
  rm -f "${build_log}"
  exit 1
fi
rm -f "${build_log}"

# Otherwise Docker creates it as root on Linux.
mkdir -p "${HOME}/.m2"

args=(--rm -i --platform "${PLATFORM}"
  -v "${PWD}:/ozone" -w /ozone
  -v "${HOME}/.m2:${CONTAINER_HOME}/.m2"
  -e VERSION -e RC -e CODESIGNINGKEY)

if [[ -t 0 ]] && [[ -t 1 ]]; then
  args+=(-t)
fi

if [[ -n "${CODESIGNINGKEY:-}" ]]; then
  for arg in "$@"; do
    if [[ "${arg}" == "-B" ]] || [[ "${arg}" == "--batch-mode" ]]; then
      echo "WARNING: signing fails with Maven batch mode (${arg})." >&2
    fi
  done

  gpgconf --launch gpg-agent
  public_key="$(mktemp)"
  trap 'rm -f "${public_key}"' EXIT
  gpg --export --armor "${CODESIGNINGKEY}" > "${public_key}"
  if [[ ! -s "${public_key}" ]]; then
    echo "No public key found for CODESIGNINGKEY=${CODESIGNINGKEY}" >&2
    exit 1
  fi
  # Docker would create a directory in place of a missing socket.
  socket="$(gpgconf --list-dirs agent-extra-socket)"
  if [[ ! -S "${socket}" ]]; then
    echo "No gpg-agent extra socket at ${socket}, check extra-socket in gpg-agent.conf" >&2
    exit 1
  fi
  # Docker Desktop exposes the forwarded socket as root:root 0660.
  args+=(--group-add 0
    -v "${public_key}:/tmp/codesigning.asc:ro"
    -v "${socket}:${CONTAINER_HOME}/.gnupg/S.gpg-agent")
  set -- bash -c 'gpg -q --import /tmp/codesigning.asc && exec "$@"' -- "$@"
fi

docker run "${args[@]}" "${IMAGE}" "$@"
