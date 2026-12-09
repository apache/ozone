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

# Environment for building Ozone release artifacts, used by run-in-docker.sh.
# Same base as apache/ozone-runner, so native libraries load in the apache/ozone image.
FROM rockylinux/rockylinux:9

RUN set -eux ; \
    dnf install -y \
      cmake \
      gcc-c++ \
      git \
      gnupg2 \
      java-17-openjdk-devel \
      patch \
      subversion \
      which \
      unzip \
    && dnf clean all

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk

# Release branches before 2.3 have no Maven Wrapper.
ARG MAVEN_VERSION=3.10.1
ARG MAVEN_SHA512=8af2fcc48ee6b8f8fc0b21054226e14404b88500df6483cdeb3ae603408f6de27b1397ac591a9fb0d98fee64f4f624fee1383efd25b8998786cda1598fb9ea39
RUN set -eux ; \
    curl -fsSL -o /tmp/maven.tar.gz \
      "https://archive.apache.org/dist/maven/maven-3/${MAVEN_VERSION}/binaries/apache-maven-${MAVEN_VERSION}-bin.tar.gz" \
    && echo "${MAVEN_SHA512}  /tmp/maven.tar.gz" | sha512sum -c - \
    && mkdir -p /opt/maven \
    && tar -xzf /tmp/maven.tar.gz -C /opt/maven --strip-components=1 \
    && rm -f /tmp/maven.tar.gz \
    && ln -s /opt/maven/bin/mvn /usr/bin/mvn
# /ozone and ~/.m2 are separate mounts, so Maven cannot hard-link artifacts into ~/.m2.
ENV MAVEN_ARGS=-Daether.installer.hardLink=false

# In case the source tree owner differs from the container user, for example with sudo.
RUN git config --system --add safe.directory '*'

# Run as the host user, so files written to the mounted source tree and ~/.m2 keep the host owner.
ARG USER_ID=1000
ARG GROUP_ID=1000
RUN set -eux ; \
    groupadd --non-unique -g "${GROUP_ID}" ozone \
    && useradd --non-unique -m -u "${USER_ID}" -g "${GROUP_ID}" ozone \
    && install -d -m 700 -o ozone -g ozone /home/ozone/.gnupg /home/ozone/.m2
USER ozone
