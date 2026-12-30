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
Documentation       Test that ozone local starts from the binary distribution
Library             OperatingSystem
Library             Process
Test Timeout        5 minutes

*** Variables ***
${LOCAL_DIR}        /tmp/ozone-local

*** Test Cases ***
Starts with default options
    # The cluster's ozone-site.xml conflicts with settings required by ozone local.
    Create Directory    ${LOCAL_DIR}/conf
    Start Process       ozone    --config    ${LOCAL_DIR}/conf    local    run    --data-dir    ${LOCAL_DIR}/data
    ...                 stdout=${LOCAL_DIR}/out    stderr=STDOUT
    Wait Until Keyword Succeeds    2min    1sec    Ozone Local Should Be Ready
    [Teardown]    Run Keywords    Terminate All Processes    AND    Remove Directory    ${LOCAL_DIR}    recursive=True

*** Keywords ***
Ozone Local Should Be Ready
    ${output} =         Get File         ${LOCAL_DIR}/out
                        Should Contain   ${output}    S3 endpoint: http://
