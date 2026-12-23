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
Documentation       Setup for Compatibility Tests
Library             OperatingSystem
Resource            ../ozone-lib/shell.robot

*** Variables ***
${EC_VERSION}         1.3.0
${FSO_VERSION}        1.3.0
${SNAPSHOT_VERSION}   1.4.0
${FILE_FLAG_VERSION}   2.2.0
${SNAPSHOT_DIFF_LIST_ALL_STATUS_VERSION}   2.1.0
${SNAPSHOT_DIFF_SUBMIT_VERSION}   2.2.0
${SNAPSHOT_DIFF_ORDERED_VERSION}   2.3.0
${HSYNC_VERSION}      2.0.0
${TESTFILE}           ${TEST_DATA_DIR}/small

*** Keywords ***
Setup Suite
    Setup Batch

Teardown Suite
    Teardown Batch
