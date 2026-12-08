# Licensed to the Apache Software Foundation (ASF) under one or moreD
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
Documentation       Test ozone admin container command
Library             BuiltIn
Resource            ../commonlib.robot
Resource            ../ozone-lib/batch.robot
Resource            ../ozone-lib/batch-shell.robot
Suite Setup         Setup Suite
Suite Teardown      Teardown Suite
Test Timeout        5 minutes

*** Variables ***
${SCM}       scm

*** Keywords ***
Setup Suite
    Setup Batch
    Kinit test user
    Create test data

Teardown Suite
    Teardown Batch

Create test data
                        Execute          ozone freon ockg -n1 -t1 -p container

Container is closed
    [arguments]     ${container}
    ${output} =         Execute          ozone admin container info "${container}"
                        Should contain   ${output}   CLOSED

# Verify that container info shows the same checksums as reconcile status
Checksums Match
    [arguments]     ${reconcile_output}    ${info_output}
    ${filter} =    Set Variable    jq -r '.[].replicas[0].dataChecksum'
    ${expected_checksum} =    File ${reconcile_output} Filtered By ${filter}
    Should Not Be Equal As Strings    ${expected_checksum}    0
    Should Not Be Equal As Strings    ${expected_checksum}    null

    FOR    ${i}    IN    0  1  2
        ${reconcile_filter} =    Set Variable    jq -r '.[].replicas[${i}].dataChecksum'
        ${reconcile_checksum} =    File ${reconcile_output} Filtered By ${reconcile_filter}
        Should Be Equal As Strings    ${reconcile_checksum}    ${expected_checksum}

        ${info_filter} =    Set Variable    jq -r '.replicas[${i}].dataChecksum'
        ${info_checksum} =    File ${info_output} Filtered By ${info_filter}
        Should Be Equal As Strings    ${reconcile_checksum}    ${info_checksum}
    END

*** Test Cases ***
Create container
    # container created is used as input in other tests, cannot defer
    ${output} =         Execute          ozone admin container create
                        Should contain   ${output}   is created
    ${container} =      Execute          echo "${output}" | grep 'is created' | cut -f2 -d' '
                        Set Suite Variable    ${CONTAINER}    ${container}

Get closed container
    ${container} =    Execute    ozone admin container list --state CLOSED --type RATIS --replication THREE --count 1 | jq -r '.[].containerID'
    IF    '${container}' == '${EMPTY}'
        ${container} =    Execute    ozone admin container list --state OPEN --type RATIS --replication THREE --count 1 | jq -r '.[].containerID'
        Execute     ozone admin container close ${container}
    END
    Set Suite Variable    ${CLOSED_CONTAINER}    ${container}

List containers
    ${output} =    Execute Later ozone admin    container list
    Assert Later    File ${output} Should
    ...    Contain    OPEN
    ...    Start With    [
    ...    End With    ]\n

List containers with explicit host
    ${output} =    Execute Later ozone admin    container list --scm ${SCM}
    Assert Later    File ${output} Should
    ...    Contain    OPEN
    ...    Start With    [
    ...    End With    ]\n

List containers with container state
    ${output} =    Execute Later ozone admin    container list --state=CLOSED
    Assert Later    File ${output} Should
    ...    Not Contain    OPEN
    ...    Start With    [
    ...    End With    ]\n

List containers with replication factor ONE
    ${output} =    Execute Later ozone admin    container list -t RATIS -r ONE
    Assert Later    File ${output} Should
    ...    Not Contain    THREE
    ...    Start With    [
    ...    End With    ]\n

List containers with replication factor THREE
    ${output} =    Execute Later ozone admin    container list -t RATIS -r THREE
    Assert Later    File ${output} Should
    ...    Not Contain    ONE
    ...    Start With    [
    ...    End With    ]\n

Container info
    ${output} =    Execute Later ozone admin    container info "${CONTAINER}"
    Assert Later    File ${output} Should
    ...    Contain    Container id: ${CONTAINER}
    ...    Contain    Pipeline id
    ...    Contain    Datanodes

Container info should fail with invalid container ID
    ${output} =    Execute Later ozone admin    container info "${CONTAINER}" -2 0.5 abc
    Assert Later    File ${output} Should
    ...    Contain    Container IDs must be positive integers.
    ...    Contain    Invalid container IDs: -2 0.5 abc

Verbose container info
    ${output} =    Execute Later ozone admin    container info --verbose "${CONTAINER}"
    Assert Later    File ${output} Should    Contain    Pipeline Info

List containers as JSON
    ${output} =    Execute Later ozone admin    container info "${CONTAINER}" --json
    ${filter} =     Set Variable    jq -r '.'
    Assert Later    File ${output} Filtered By ${filter} Should
    ...    Contain    containerInfo
    ...    Contain    pipeline
    ...    Contain    replicas
    ...    Contain    writePipelineID

Report containers as JSON
    ${output} =    Execute Later ozone admin    container report --json
    ${filter} =     Set Variable    grep -v 'until Replication Manager completes its first run' | jq -r '.'
    Assert Later    File ${output} Filtered By ${filter} Should
    ...    Contain    reportTimeStamp
    ...    Contain    stats
    ...    Contain    samples

List all containers
    ${output} =    Execute Later ozone admin    container list --all
    Assert Later    File ${output} Should
    ...    Contain    OPEN
    ...    Start With    [
    ...    End With    ]\n

List all containers according to count (batchSize)
    ${output} =    Execute Later ozone admin    container list --all --count 10
    Assert Later    File ${output} Should
    ...    Contain    OPEN
    ...    Start With    [
    ...    End With    ]\n

List all containers from a particular container ID
    ${output} =    Execute Later ozone admin    container list --all --start 2
    Assert Later    File ${output} Should
    ...    Contain    OPEN
    ...    Start With    [
    ...    End With    ]\n

Check JSON array parsing
    ${output} =    Execute Later ozone admin    container list
    Assert Later    File ${output} Should
    ...    Start With    [
    ...    Contain    containerID
    ...    End With    ]\n
    ${filter} =     Set Variable    jq -r '.[].containerID'
    Assert Later    File ${output} Filtered By ${filter} Should    Not Be Equal    '${EMPTY}'

Check state filtering with JSON array format
    ${output} =    Execute Later ozone admin    container list --state=OPEN
    Assert Later    File ${output} Should
    ...    Start With    [
    ...    End With    ]\n
    ${filter} =     Set Variable    jq -r '.[].state'
    Assert Later    File ${output} Filtered By ${filter} Should
    ...    Contain    OPEN
    ...    Not Contain    CLOSED

Check count limit with JSON array format
    FOR    ${i}    IN    1  2  3  4  5
        ${output} =    Execute Later ozone admin    container create
        Assert Later    File ${output} Should    Contain    is created
    END
    ${output} =    Execute Later ozone admin    container list --count 5
    ${filter} =     Set Variable    grep -v 'Container list has more containers' | jq -r 'length'
    Assert Later    File ${output} Filtered By ${filter} Should    Be Equal As Integers    5

Incomplete command
    ${output} =    Execute Later ozone admin    container
    Assert Later    File ${output} Should
    ...    Contain    Missing required subcommand
    ...    Contain    list
    ...    Contain    info
    ...    Contain    create
    ...    Contain    close
    ...    Contain    report
    ...    Contain    reconcile

#List containers on unknown host
#    ${output} =         Execute And Ignore Error     ozone admin --verbose container list --scm unknown-host
#                        Should contain   ${output}   Invalid host name

Cannot reconcile open container
    # Reconciling and querying status of open containers is not supported
    ${result} =    Execute Later ozone admin    container reconcile "${CONTAINER}"
    Assert Later    File ${result} Should    Contain    Failed to trigger reconciliation
    ${result} =    Execute Later ozone admin    container reconcile --status "${CONTAINER}"
    Assert Later    File ${result} Should    Contain    Failed to process reconciliation status

Close container
    Execute Later and Expect No Output For ozone admin    container close "${CONTAINER}"
    # The container may either be in CLOSED or CLOSING state at this point
    ${output} =    Execute Later ozone admin    container info "${CONTAINER}"
    Assert Later    File ${output} Should    Contain    CLOS

Reconcile closed container
    # Reconcile closed container needs CLOSED_CONTAINER to be fully closed
    Wait until keyword succeeds    1min    5sec    Container is closed    ${CLOSED_CONTAINER}
    ${reconcile_output} =    Execute Later ozone admin    container reconcile --status "${CLOSED_CONTAINER}"
    ${info_output} =    Execute Later ozone admin    container info "${CLOSED_CONTAINER}" --json

    Assert Later    Checksums Match    ${reconcile_output}    ${info_output}

    # Check that reconcile CLI returns success. Without fault injection, there is no change expected to the
    # container's checksums to indicate it made a difference
    ${output} =    Execute Later ozone admin     container reconcile ${CLOSED_CONTAINER}
    Assert Later    File ${output} Should    Not Contain    Failed

Execute Batch for testuser
    Execute Batch

Test with non-admin user
    Skip If   '${SECURITY_ENABLED}' != 'true'    only if security is enabled

    Kinit test user     testuser2     testuser2.keytab

    # Cannot close container without admin privilege
    Assert Later Access Denied For ozone admin    container close "${CONTAINER}"
    # Cannot create container without admin privilege
    Assert Later Access Denied For ozone admin    container create
    # Cannot reconcile container without admin privilege
    Assert Later Access Denied For ozone admin    container reconcile "${CLOSED_CONTAINER}"
