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

*** Settings ***
Documentation       Check whether the snapshot local data YAML files of this OM are zstd compressed
Library             OperatingSystem
Resource            ../commonlib.robot
Test Timeout        5 minutes

*** Variables ***
${COMPRESSED}       false
${YAML_DIR}         /data/metadata/db.snapshots/checkpointState

*** Keywords ***
Snapshot local data YAML files should match compression
    @{files} =    List Files In Directory    ${YAML_DIR}    om.db-*.yaml    absolute
    Should Not Be Empty    ${files}
    FOR    ${file}    IN    @{files}
        ${is_zstd} =    Is Zstd Compressed    ${file}
        Should Be Equal As Strings    ${is_zstd}    ${COMPRESSED}    ${file}    ignore_case=True
    END

*** Test Cases ***
Check snapshot local data YAML compression
    Wait Until Keyword Succeeds    2min    5sec    Snapshot local data YAML files should match compression
