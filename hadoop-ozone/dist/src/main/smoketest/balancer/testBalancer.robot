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
Documentation       Smoketest ozone cluster startup
Library             OperatingSystem
Library             String
Library             Collections
Resource            ../commonlib.robot
Resource            ../ozone-lib/shell.robot

Suite Setup         Get Security Enabled From Config

Test Timeout        20 minutes

*** Variables ***
${HOST}                             datanode1
${VOLUME}                           volume1
${BUCKET}                           bucket1
${SIZE}                             104857600


** Keywords ***
Prepare For Tests
    Execute             dd if=/dev/urandom of=/tmp/100mb bs=1048576 count=100
    Run Keyword if      '${SECURITY_ENABLED}' == 'true'     Kinit test user    testuser    testuser.keytab
    Ozone Shell Batch
    ...    volume create /${VOLUME}
    ...    bucket create --replication ${REPLICATION} --type ${TYPE} /${VOLUME}/${BUCKET}


Datanode In Maintenance Mode
    ${uuid} =    Get Uuid
    ${result} =             Execute                         ozone admin datanode maintenance ${HOST}
                            Should Contain                  ${result}             Entering maintenance mode on datanode
    Wait Until Keyword Succeeds      30sec   5sec    Datanode ${uuid} State Is MAINTENANCE
    Wait Until Keyword Succeeds      3min    10sec   Related pipelines are closed
    RETURN    ${uuid}

Related pipelines are closed
    ${result} =         Execute          ozone admin datanode list | awk -v RS= '{$1=$1}1'|grep MAINT | sed -e 's/^.*pipelines: \\(.*\\)$/\\1/'
                        Should Contain Any   ${result}   CLOSED   No related pipelines or the node is not in Healthy state.

Datanode Recommission ${uuid}
    ${result} =             Execute                         ozone admin datanode recommission ${HOST}
                            Should Contain                  ${result}             Started recommissioning datanode
                            Wait Until Keyword Succeeds      2min    5sec    Datanode ${uuid} State Is IN_SERVICE
                            Wait Until Keyword Succeeds      5min    5sec    All Containers And Replicas Are Closed

Datanode ${uuid} State Is ${state}
    ${result} =    Execute    ozone admin datanode list --node-id ${uuid}
    Should Contain    ${result}    ${state}

All Containers And Replicas Are Closed
    ${containers} =    Set Variable    ${TEMPDIR}/containers.json
    ${infos} =    Set Variable    ${TEMPDIR}/container_infos.json

    Execute    ozone admin container list > ${containers}
    # container states
    ${states} =             Execute          jq -r '.[].state' ${containers} | sort -u
                            Should Be Equal   ${states}   CLOSED
    # replica states
    ${ids} =    Execute    jq -r '.[].containerID' ${containers} | xargs
    Execute    ozone admin container info --json ${ids} > ${infos}
    ${replica_states} =     Execute    jq -r '.[].replicas[].state' ${infos} | sort -u
                            Should Be Equal   ${replica_states}   CLOSED
    [teardown]    Remove Files    ${containers}    ${infos}

Run Container Balancer
    ${result} =             Execute                         ozone admin containerbalancer start -t 0.1 -d 100 -i 3
                            Should Contain                  ${result}             Container Balancer started successfully.

Run Container Balancer Excluding All Containers
    ${all_containers} =    Get All Container IDs
    ${exclude_containers} =    Replace String    ${all_containers}    ${SPACE}    ,
    ${result} =             Execute                         ozone admin containerbalancer start --exclude-containers "${exclude_containers}" -t 0.1 -d 100 -i 3
                            Should Contain                  ${result}             Container Balancer started successfully.

Wait Finish Of Balancing
    ${result} =             Execute                         ozone admin containerbalancer status
                            Wait Until Keyword Succeeds      4min    10sec    ContainerBalancer is Not Running

Verify Balancer Iteration
    [arguments]       ${output}    ${number}
    Should Contain    ${output}    ContainerBalancer is Running.
    Should Contain    ${output}    Started at:
    Should Contain    ${output}    Container Balancer Configuration values:
    Should Contain    ${output}    Iteration number ${number}                    collapse_spaces=True
    Should Contain    ${output}    Scheduled to move containers                  collapse_spaces=True
    Should Contain    ${output}    Balancing duration:
    Should Contain    ${output}    Iteration duration
    Should Contain    ${output}    Current iteration info:

Verify Balancer Iteration History
    [arguments]       ${output}
    Should Contain                  ${output}             Completed iteration history:
    Should Contain X Times          ${output}             Size scheduled to move                    1      collapse_spaces=True
    Should Contain X Times          ${output}             Moved data size                           1      collapse_spaces=True
    Should Contain X Times          ${output}             Scheduled to move containers              1      collapse_spaces=True
    Should Contain X Times          ${output}             Already moved containers                  1      collapse_spaces=True
    Should Contain X Times          ${output}             Failed to move containers 0               1      collapse_spaces=True
    Should Contain X Times          ${output}             Failed to move containers by timeout 0    1      collapse_spaces=True
    Should Contain                  ${output}             Iteration result ITERATION_COMPLETED             collapse_spaces=True

Run Balancer Status
    ${result} =      Execute                         ozone admin containerbalancer status
                     Should Contain                  ${result}             ContainerBalancer is Running.

Run Balancer Verbose Status
    ${result} =      Execute                         ozone admin containerbalancer status --verbose
                     Verify Balancer Iteration       ${result}             1
                     Should Contain                  ${result}             Iteration result -    collapse_spaces=True


Run Balancer Verbose History Status
    ${result} =    Execute                         ozone admin containerbalancer status --verbose --history
                   Verify Balancer Iteration            ${result}             1
                   Verify Balancer Iteration History    ${result}

ContainerBalancer is Not Running
    ${result} =         Execute          ozone admin containerbalancer status
                        Should contain   ${result}   ContainerBalancer is Not Running.

Create Multiple Keys
    [arguments]             ${NUM_KEYS}
    ${file} =    Set Variable    /tmp/100mb
    FOR     ${INDEX}        IN RANGE                ${NUM_KEYS}
            ${fileName} =           Set Variable            file-${INDEX}.txt
            ${key} =    Set Variable    /${VOLUME}/${BUCKET}/${fileName}
            LOG             ${fileName}
            Create Key    ${key}    ${file}    --replication=${REPLICATION} --type=${TYPE}
    END

Datanode Usageinfo
    [arguments]             ${uuid}
    ${result} =             Execute               ozone admin datanode usageinfo --node-id=${uuid}
                            Should Contain                  ${result}             Ozone Used

Get Uuid
    ${result} =             Execute          ozone admin datanode list | awk -v RS= '{$1=$1}1'| grep ${HOST} | sed -e 's/Datanode: //'|sed -e 's/ .*$//'
    [return]          ${result}

Close All Containers
    ${containers} =    Get All Container IDs    --state OPEN
    IF    '${containers}' != '${EMPTY}'
        ${containers} =    Split String   ${containers}
        FOR    ${container}    IN    @{containers}
            Execute    ozone admin container close ${container}
        END
    END
    ${containers} =    Get All Container IDs
    Should Not Be Empty    ${containers}
    Wait until keyword succeeds    4min    10sec    All container is closed

All container is closed
    ${output} =         Execute           ozone admin container list --state OPEN
                        Should Be Equal   ${output}   [ ]

Get All Container IDs
    [Documentation]    Fetches all container IDs from standard text output using awk
    [arguments]    ${filter}=${EMPTY}
    ${file} =    Set Variable    ${TEMPDIR}/containers.json
    Execute    ozone admin container list ${filter} > ${file}
    ${output} =    Get File    ${file}
    Log    ${output}
    ${result} =    Execute    jq -r '.[].containerID' ${file} | xargs
    [teardown]    Remove File    ${file}
    [return]           ${result}

Get Datanode Ozone Used Bytes Info
    [arguments]             ${uuid}
    ${json} =    Execute    ozone admin datanode usageinfo --node-id=${uuid} --json
    ${result} =    Execute    echo '${json}' | jq '.[].ozoneUsed'
    [return]          ${result}

Datanode ${uuid} Usage ${assertion}
    [arguments]    ${value}
    ${used_bytes} =    Get Datanode Ozone Used Bytes Info    ${uuid}
    Run Keyword    ${assertion}    ${value}    ${used_bytes}

** Test Cases ***
Verify exclude command CLI for Container Balancer
    Prepare For Tests

    ${uuid} =    Datanode In Maintenance Mode

    Datanode Usageinfo          ${uuid}

    Create Multiple Keys          3

    Close All Containers

    ${datanodeOzoneUsedBytesInfo} =    Get Datanode Ozone Used Bytes Info          ${uuid}
    Should Be True    ${datanodeOzoneUsedBytesInfo} < ${SIZE}

    Datanode Recommission ${uuid}

    Run Container Balancer Excluding All Containers

    Wait Finish Of Balancing

    Datanode ${uuid} Usage Should Be Equal As Integers    ${datanodeOzoneUsedBytesInfo}

Verify Container Balancer for RATIS/EC containers

    ${uuid} =                   Get Uuid
    Datanode Usageinfo          ${uuid}

    ${datanodeOzoneUsedBytesInfo} =    Get Datanode Ozone Used Bytes Info          ${uuid}
    Should Be True    ${datanodeOzoneUsedBytesInfo} < ${SIZE}

    Run Container Balancer

    Run Balancer Status

    Run Balancer Verbose Status

    Wait Until Keyword Succeeds    90s    5sec   Run Balancer Verbose History Status

    Wait Finish Of Balancing

    Wait Until Keyword Succeeds    90s    5sec    Datanode ${uuid} Usage Should Not Be Equal As Integers    ${datanodeOzoneUsedBytesInfo}

    ${datanodeOzoneUsedBytesInfoAfterContainerBalancing} =    Get Datanode Ozone Used Bytes Info          ${uuid}
    #We need to ensure that after balancing, the amount of data recorded on each datanode falls within the following ranges:
    #{SIZE}*3 < used < {SIZE}*3.5 for RATIS containers, and {SIZE}*0.7 < used < {SIZE}*1.5 for EC containers.
    Should Be True    ${datanodeOzoneUsedBytesInfoAfterContainerBalancing} < ${SIZE} * ${UPPER_LIMIT}
    Should Be True    ${datanodeOzoneUsedBytesInfoAfterContainerBalancing} > ${SIZE} * ${LOWER_LIMIT}
