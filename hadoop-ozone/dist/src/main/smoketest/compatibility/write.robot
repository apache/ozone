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
Documentation       Write Compatibility
Resource            ../ozone-lib/shell.robot
Resource            setup.robot
Resource            ../lib/fs.robot
Resource            ../ozone-lib/freon.robot
Resource            ../ozone-lib/batch.robot
Resource            ../ozone-lib/batch-shell.robot
Suite Setup         Setup Suite
Suite Teardown      Teardown Suite
Test Timeout        5 minutes

*** Variables ***
${ENCRYPTION_KEY}    key1
${FSO_BUCKET}        vol1/fso-bucket-${CLIENT_VERSION}
${SNAPSHOT1}         snapshot-1-${CLIENT_VERSION}
${SNAPSHOT2}         snapshot-2-${CLIENT_VERSION}
${SNAPSHOT3}         snapshot-3-${CLIENT_VERSION}
${SNAPSHOT_KEY1}     snapdiff-key1-${CLIENT_VERSION}
${SNAPSHOT_KEY2}     snapdiff-key2-${CLIENT_VERSION}


*** Keywords ***
Expected Snapshot Diff Output
    IF   '${CLUSTER_VERSION}' < '${SNAPSHOT_DIFF_SUBMIT_VERSION}' or '${CLIENT_VERSION}' < '${SNAPSHOT_DIFF_SUBMIT_VERSION}'
        RETURN    Snapshot diff job is IN_PROGRESS
    ELSE
        RETURN    Submitting a new job
    END


*** Test Cases ***
Create Bucket With Replication Type
    Pass Execution If    '${CLIENT_VERSION}' < '${EC_VERSION}'    Client does not support EC
    Pass Execution If    '${CLUSTER_VERSION}' < '${EC_VERSION}'   Cluster does not support EC
    Execute Later and Expect No Output For ozone sh    bucket create --replication 3 --type RATIS /vol1/ratis-${CLIENT_VERSION}
    Execute Later and Expect No Output For ozone sh    bucket create --replication rs-3-2-1024k --type EC /vol1/ecbucket-${CLIENT_VERSION}

Create Encrypted Bucket
    Execute Later and Expect No Output For ozone sh    bucket create -k ${ENCRYPTION_KEY} /vol1/encrypted-${CLIENT_VERSION}

Create Key in Encrypted Bucket
    Execute Later and Expect No Output For ozone sh    key put /vol1/encrypted-${CLIENT_VERSION}/key ${TESTFILE}

Key Can Be Written
    Execute Later and Expect No Output For ozone sh    key put /vol1/bucket1/key-${CLIENT_VERSION} ${TESTFILE}

Key Can Be Written To Bucket With Replication Type
    Pass Execution If    '${CLUSTER_VERSION}' < '${EC_VERSION}'   Cluster does not support EC
    Execute Later and Expect No Output For ozone sh    key put /vol1/ratis-${CLUSTER_VERSION}/key-${CLIENT_VERSION} ${TESTFILE}
    Execute Later and Expect No Output For ozone sh    key put /vol1/ecbucket-${CLUSTER_VERSION}/key-${CLIENT_VERSION} ${TESTFILE}

Key Can Be Deleted
    Execute Later and Expect No Output For ozone sh    key put /vol1/bucket1/to-be-deleted-${CLIENT_VERSION} ${TESTFILE}
    Execute Later and Expect No Output For ozone sh    key delete /vol1/bucket1/to-be-deleted-${CLIENT_VERSION}

FSO Bucket Can Be Created
    Pass Execution If    '${CLIENT_VERSION}' < '${FSO_VERSION}'    Client does not support FSO
    Pass Execution If    '${CLUSTER_VERSION}' < '${FSO_VERSION}'   Cluster does not support FSO
    Execute Later and Expect No Output For ozone sh    bucket create --layout FILE_SYSTEM_OPTIMIZED ${FSO_BUCKET}

Snapshot Can Be Created
    Pass Execution If    '${CLIENT_VERSION}' < '${SNAPSHOT_VERSION}'    Client does not support snapshots
    Pass Execution If    '${CLUSTER_VERSION}' < '${SNAPSHOT_VERSION}'   Cluster does not support snapshots

    Execute Later ozone sh    snapshot create ${FSO_BUCKET} ${SNAPSHOT1}
    Execute Later and Expect No Output For ozone sh    key put ${FSO_BUCKET}/${SNAPSHOT_KEY1} ${TESTFILE}
    Execute Later ozone sh    snapshot create ${FSO_BUCKET} ${SNAPSHOT2}
    Execute Later and Expect No Output For ozone sh    key put ${FSO_BUCKET}/${SNAPSHOT_KEY2} ${TESTFILE}
    Execute Later ozone sh    snapshot create ${FSO_BUCKET} ${SNAPSHOT3}

Snapshot Can Be Deleted
    Pass Execution If    '${CLIENT_VERSION}' < '${SNAPSHOT_VERSION}'    Client does not support snapshots
    Pass Execution If    '${CLUSTER_VERSION}' < '${SNAPSHOT_VERSION}'   Cluster does not support snapshots

    ${snapshot_to_delete} =    Set Variable    snapshot-delete-${CLIENT_VERSION}
    Execute Later ozone sh    snapshot create ${FSO_BUCKET} ${snapshot_to_delete}
    Execute Later and Expect No Output For ozone sh    snapshot delete ${FSO_BUCKET} ${snapshot_to_delete}
    ${output} =    Execute Later ozone sh    snapshot ls ${FSO_BUCKET}
    ${filter} =    Set Variable    jq '[.[] | select(.name == "${snapshot_to_delete}") | .snapshotStatus] | if length > 0 then .[] else "SNAPSHOT_DELETED" end'
    Assert Later    File ${output} Filtered By ${filter} Should    Contain    SNAPSHOT_DELETED

Snapshot Diff Can Be Requested
    Pass Execution If    '${CLIENT_VERSION}' < '${SNAPSHOT_VERSION}'    Client does not support snapshots
    Pass Execution If    '${CLUSTER_VERSION}' < '${SNAPSHOT_VERSION}'   Cluster does not support snapshots

    ${output} =    Execute Later ozone sh    snapshot diff ${FSO_BUCKET} ${SNAPSHOT1} ${SNAPSHOT2}
    ${expected} =    Expected Snapshot Diff Output
    Assert Later    File ${output} Should    Contain    ${expected}

Snapshot Diff --get-report Submits Job On Old Cluster
    Pass Execution If    '${CLIENT_VERSION}' < '${SNAPSHOT_DIFF_SUBMIT_VERSION}'    Client does not support snapshot diff submit
    Pass Execution If    '${CLUSTER_VERSION}' < '${SNAPSHOT_VERSION}'   Cluster does not support snapshots
    Pass Execution If    '${CLUSTER_VERSION}' >= '${SNAPSHOT_DIFF_SUBMIT_VERSION}'    Cluster supports snapshot diff submit, no fallback

    ${output} =    Execute Later ozone sh    snapshot diff --get-report ${FSO_BUCKET} ${SNAPSHOT2} ${SNAPSHOT3}
    ${expected} =    Expected Snapshot Diff Output
    Assert Later    File ${output} Should    Contain    ${expected}

Snapshot Diff Can Be --ordered
    Pass Execution If    '${CLIENT_VERSION}' < '${SNAPSHOT_DIFF_ORDERED_VERSION}'    Client does not support ordered snapshots
    Pass Execution If    '${CLUSTER_VERSION}' < '${SNAPSHOT_VERSION}'                Cluster does not support snapshots

    ${output} =    Execute Later ozone sh    snapshot diff --ordered ${FSO_BUCKET} ${SNAPSHOT1} ${SNAPSHOT3}
    ${expected} =    Expected Snapshot Diff Output
    Assert Later    File ${output} Should    Contain    ${expected}

# execute batch before any ozone fs or other non-sh commands
Execute Batch Shell
    Execute Batch

Dir Can Be Created
    Execute    ozone fs -mkdir o3fs://bucket1.vol1/dir-${CLIENT_VERSION}

File Can Be Put
    Execute    ozone fs -put ${TESTFILE} o3fs://bucket1.vol1/dir-${CLIENT_VERSION}/file-${CLIENT_VERSION}

File Can Be Put To Bucket With Replication Type
    Pass Execution If    '${CLUSTER_VERSION}' < '${EC_VERSION}'   Cluster does not support EC
    Execute         ozone fs -put ${TESTFILE} ofs://om/vol1/ratis-${CLUSTER_VERSION}/file-${CLIENT_VERSION}
    Execute         ozone fs -put ${TESTFILE} ofs://om/vol1/ecbucket-${CLUSTER_VERSION}/file-${CLIENT_VERSION}

File Can Be Deleted
    Execute    ozone fs -put ${TESTFILE} o3fs://bucket1.vol1/dir-${CLIENT_VERSION}/to-be-deleted
    Execute    ozone fs -rm -skipTrash o3fs://bucket1.vol1/dir-${CLIENT_VERSION}/to-be-deleted

FSO Bucket Can Be Written To
    Pass Execution If    '${CLIENT_VERSION}' < '${FSO_VERSION}'    Client does not support FSO
    Pass Execution If    '${CLUSTER_VERSION}' < '${FSO_VERSION}'   Cluster does not support FSO
    Execute    ozone fs -mkdir -p ofs://om/${FSO_BUCKET}/dir/subdir
    Execute    ozone fs -put ${TESTFILE} ofs://om/${FSO_BUCKET}/dir/subdir/file

HSync Can Be Used To Create Keys
    Pass Execution If    '${CLIENT_VERSION}' < '${HSYNC_VERSION}'    Client does not support HSYNC
    Pass Execution If    '${CLUSTER_VERSION}' < '${HSYNC_VERSION}'   Cluster does not support HSYNC
    ${o3fspath} =   Format FS URL         o3fs     vol1    bucket1
    Freon DFSG      sync=HSYNC    n=1    path=${o3fspath}
    ${pfspath} =    Format FS URL         ofs      $vol1    bucket1
    Freon DFSG      sync=HSYNC    n=1    path=${pfspath}
