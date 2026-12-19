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
Suite Setup         Skip If    '${RANGER_ENDPOINT_URL}' == ''    No Ranger
Documentation       Smoke test for S3 STS AssumeRole + Temp Creds
Resource            ./ozone-secure-sts.resource
Test Timeout        10 minutes

*** Variables ***
${ICEBERG_SVC_CATALOG_USER}             svc-iceberg-rest-catalog
${ICEBERG_ALL_ACCESS_ROLE_OBS}          iceberg-data-all-access-obs
${ICEBERG_ALL_ACCESS_ROLE_FSO}          iceberg-data-all-access-fso
${ICEBERG_MULTI_BUCKET_ROLE}            iceberg-data-all-access-multi
# Role used for sts-bucket-* resources. The create/delete bucket smoke tests need it so they can create a 
# temporary bucket, exercise the session policy under test, and then clean up that bucket in the same test.
${STS_TEMP_BUCKET_ROLE}                 sts-temp-bucket-access
${ICEBERG_READ_ONLY_ROLE_OBS}           iceberg-data-read-only-obs
${ICEBERG_READ_ONLY_ROLE_FSO}           iceberg-data-read-only-fso
${ICEBERG_BUCKET_OBS}                   iceberg-obs
${ICEBERG_BUCKET_FSO}                   iceberg-fso
${ICEBERG_LAYOUT_OBS}                   OBJECT_STORE
${ICEBERG_LAYOUT_FSO}                   FILE_SYSTEM_OPTIMIZED
${ICEBERG_BUCKET_TESTFILE}              file1.txt
${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}      arn:aws:iam::123456789012:role/${ICEBERG_ALL_ACCESS_ROLE_OBS}
${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}      arn:aws:iam::123456789012:role/${ICEBERG_ALL_ACCESS_ROLE_FSO}
${ICEBERG_MULTI_BUCKET_ROLE_ARN}        arn:aws:iam::123456789012:role/${ICEBERG_MULTI_BUCKET_ROLE}
${STS_TEMP_BUCKET_ROLE_ARN}             arn:aws:iam::123456789012:role/${STS_TEMP_BUCKET_ROLE}
${READ_ONLY_ROLE_OBS_ARN}               arn:aws:iam::123456789012:role/${ICEBERG_READ_ONLY_ROLE_OBS}
${READ_ONLY_ROLE_FSO_ARN}               arn:aws:iam::123456789012:role/${ICEBERG_READ_ONLY_ROLE_FSO}
${PARTIAL_LIST_ALL_BUCKETS_VOL_READ_ROLE}       partial-list-all-buckets-vol-read
${PARTIAL_LIST_ALL_BUCKETS_VOL_LIST_ROLE}       partial-list-all-buckets-vol-list
${PARTIAL_BUCKET_READ_ROLE}                     partial-bucket-read
${PARTIAL_BUCKET_READ_UPLOAD_PREFIX_ROLE}       partial-bucket-read-upload-prefix
${PARTIAL_BUCKET_LIST_ROLE}                     partial-bucket-list
${PARTIAL_BUCKET_WRITE_ROLE}                    partial-bucket-write
${PARTIAL_BUCKET_READ_ACL_ROLE}                 partial-bucket-read-acl
${PARTIAL_PUT_OBJECT_KEY_CREATE_ROLE}           partial-put-object-key-create
${PARTIAL_PUT_OBJECT_KEY_WRITE_ROLE}            partial-put-object-key-write
${ACTION_MATCHES_PUTOBJECT_READ_ROLE}           action-matches-putobject-read
${ACTION_MATCHES_PUTOBJECT_CREATE_WRITE_ROLE}   action-matches-putobject-create-write
${ACTION_MATCHES_GETOBJECT_PUTOBJECT_ROLE}      action-matches-getobject-putobject
${ACTION_MATCHES_UPLOADPARTCOPY_EXPECTED_OWNER_ROLE}  action-matches-uploadpartcopy-expected-owner
${ACTION_MATCHES_GET_STAR_READ_ROLE}            action-matches-get-star-read
${PARTIAL_LIST_ALL_BUCKETS_VOL_READ_ROLE_ARN}   arn:aws:iam::123456789012:role/${PARTIAL_LIST_ALL_BUCKETS_VOL_READ_ROLE}
${PARTIAL_LIST_ALL_BUCKETS_VOL_LIST_ROLE_ARN}   arn:aws:iam::123456789012:role/${PARTIAL_LIST_ALL_BUCKETS_VOL_LIST_ROLE}
${PARTIAL_BUCKET_READ_ROLE_ARN}                 arn:aws:iam::123456789012:role/${PARTIAL_BUCKET_READ_ROLE}
${PARTIAL_BUCKET_READ_UPLOAD_PREFIX_ROLE_ARN}   arn:aws:iam::123456789012:role/${PARTIAL_BUCKET_READ_UPLOAD_PREFIX_ROLE}
${PARTIAL_BUCKET_LIST_ROLE_ARN}                 arn:aws:iam::123456789012:role/${PARTIAL_BUCKET_LIST_ROLE}
${PARTIAL_BUCKET_WRITE_ROLE_ARN}                arn:aws:iam::123456789012:role/${PARTIAL_BUCKET_WRITE_ROLE}
${PARTIAL_BUCKET_READ_ACL_ROLE_ARN}             arn:aws:iam::123456789012:role/${PARTIAL_BUCKET_READ_ACL_ROLE}
${PARTIAL_PUT_OBJECT_KEY_CREATE_ROLE_ARN}       arn:aws:iam::123456789012:role/${PARTIAL_PUT_OBJECT_KEY_CREATE_ROLE}
${PARTIAL_PUT_OBJECT_KEY_WRITE_ROLE_ARN}        arn:aws:iam::123456789012:role/${PARTIAL_PUT_OBJECT_KEY_WRITE_ROLE}
${ACTION_MATCHES_PUTOBJECT_READ_ROLE_ARN}       arn:aws:iam::123456789012:role/${ACTION_MATCHES_PUTOBJECT_READ_ROLE}
${ACTION_MATCHES_PUTOBJECT_CREATE_WRITE_ROLE_ARN}  arn:aws:iam::123456789012:role/${ACTION_MATCHES_PUTOBJECT_CREATE_WRITE_ROLE}
${ACTION_MATCHES_GETOBJECT_PUTOBJECT_ROLE_ARN}  arn:aws:iam::123456789012:role/${ACTION_MATCHES_GETOBJECT_PUTOBJECT_ROLE}
${ACTION_MATCHES_UPLOADPARTCOPY_EXPECTED_OWNER_ROLE_ARN}  arn:aws:iam::123456789012:role/${ACTION_MATCHES_UPLOADPARTCOPY_EXPECTED_OWNER_ROLE}
${ACTION_MATCHES_GET_STAR_READ_ROLE_ARN}        arn:aws:iam::123456789012:role/${ACTION_MATCHES_GET_STAR_READ_ROLE}
${STS_LINK_BUCKET_ROLE}                 sts-link-bucket-role
${STS_LINK_BUCKET_ROLE_ARN}             arn:aws:iam::123456789012:role/${STS_LINK_BUCKET_ROLE}
${STS_LINK_BUCKET_SOURCE}               sts-link-bucket-source
${STS_LINK_BUCKET_LINKED}               s3v-sts-link-bucket-source
${STS_LINK_BUCKET_TESTFILE}             link-bucket-testfile.txt
${STS_LINK_BUCKET_CHAIN_SOURCE}         sts-chain-source
${STS_LINK_BUCKET_CHAIN_INTERMEDIATE}   s3v-sts-chain-intermediate
${STS_LINK_BUCKET_CHAIN_FINAL}          s3v-sts-chain-final
${STS_LINK_BUCKET_CHAIN_TESTFILE}       chain-link-testfile.txt
${STS_BUCKET_TO_DELETE}                 sts-bucket-to-delete
${TEST_USER_ADMIN}                      testuser
${TEST_USER_NON_ADMIN}                  testuser2
@{ICEBERG_LISTABLE_OBJECT_KEYS_OBS}     file1.txt    file1again.txt    folder/pepper.txt    folder/salt.txt    userA/userA.txt    userB/userB.txt    userAfile.txt    zeroByteFile    zeroByteFolder/
@{ICEBERG_LISTABLE_OBJECT_KEYS_FSO}     file1.txt    file1again.txt    folder/    folder/pepper.txt    folder/salt.txt    userA/    userA/userA.txt    userAfile.txt    userB/    userB/userB.txt    zeroByteFile    zeroByteFolder
@{ICEBERG_PREFIX_USERA_OBS}             userA/userA.txt
@{ICEBERG_PREFIX_USERA_FSO}             userA/    userA/userA.txt
@{ICEBERG_PREFIX_USERA_STAR_OBS}        userA/userA.txt    userAfile.txt
@{ICEBERG_PREFIX_USERA_STAR_FSO}        userA/    userA/userA.txt
@{ICEBERG_PREFIX_USER_OBS}              userA/userA.txt    userB/userB.txt    userAfile.txt
@{ICEBERG_PREFIX_USER_FSO}              userA/    userA/userA.txt    userB/    userB/userB.txt    userAfile.txt
${STS_BUCKET_TAGGING_JSON}              {"TagSet":[{"Key":"sts-tag","Value":"sts-value"}]}
${STS_LIFECYCLE_JSON}                   {"Rules":[{"ID":"sts-lifecycle-rule","Prefix":"sts-lifecycle-unused/","Status":"Enabled","Expiration":{"Days":1}}]}

*** Keywords ***
Populate Iceberg Bucket
    [Arguments]    ${bucket}    ${layout}

    ${local_path} =    Set Variable    ${TEMP_DIR}/iceberg-test-content

    Create File    ${local_path}    iceberg test content
    Create File    ${TEMP_DIR}/zeroByteFile

    Ozone Shell Batch
    ...    bucket create --layout ${layout} /s3v/${bucket}
    ...    key put /s3v/${bucket}/file1.txt ${local_path}
    ...    key put /s3v/${bucket}/file1again.txt ${local_path}
    ...    key put /s3v/${bucket}/folder/pepper.txt ${local_path}
    ...    key put /s3v/${bucket}/folder/salt.txt ${local_path}
    ...    key put /s3v/${bucket}/userA/userA.txt ${local_path}
    ...    key put /s3v/${bucket}/userB/userB.txt ${local_path}
    ...    key put /s3v/${bucket}/userAfile.txt ${local_path}
    ...    key put /s3v/${bucket}/zeroByteFile ${TEMP_DIR}/zeroByteFile
    # Upload an explicit folder marker object to match AWS semantics.
    ...    key put /s3v/${bucket}/zeroByteFolder/ ${TEMP_DIR}/zeroByteFile

Setup Test Data

    Populate Iceberg Bucket       ${ICEBERG_BUCKET_OBS}    ${ICEBERG_LAYOUT_OBS}
    Populate Iceberg Bucket       ${ICEBERG_BUCKET_FSO}    ${ICEBERG_LAYOUT_FSO}

    Create File                   ${TEMP_DIR}/${STS_LINK_BUCKET_TESTFILE}    link bucket test content
    Create File                   ${TEMP_DIR}/${STS_LINK_BUCKET_CHAIN_TESTFILE}    chained link test content

    Ozone Shell Batch
    # Create a source bucket and a same-volume linked bucket (s3v/source -> s3v/s3v-source).
    ...    bucket create --layout ${ICEBERG_LAYOUT_OBS} /s3v/${STS_LINK_BUCKET_SOURCE}
    ...    key put /s3v/${STS_LINK_BUCKET_SOURCE}/${STS_LINK_BUCKET_TESTFILE} ${TEMP_DIR}/${STS_LINK_BUCKET_TESTFILE}
    ...    bucket link /s3v/${STS_LINK_BUCKET_SOURCE} /s3v/${STS_LINK_BUCKET_LINKED}
    # Create source <- intermediate <- final chained links in s3v.
    ...    bucket create --layout ${ICEBERG_LAYOUT_OBS} /s3v/${STS_LINK_BUCKET_CHAIN_SOURCE}
    ...    key put /s3v/${STS_LINK_BUCKET_CHAIN_SOURCE}/${STS_LINK_BUCKET_CHAIN_TESTFILE} ${TEMP_DIR}/${STS_LINK_BUCKET_CHAIN_TESTFILE}
    ...    bucket link /s3v/${STS_LINK_BUCKET_CHAIN_SOURCE} /s3v/${STS_LINK_BUCKET_CHAIN_INTERMEDIATE}
    ...    bucket link /s3v/${STS_LINK_BUCKET_CHAIN_INTERMEDIATE} /s3v/${STS_LINK_BUCKET_CHAIN_FINAL}
    # Create bucket for DeleteBucket scenario
    ...    bucket create --layout ${ICEBERG_LAYOUT_OBS} /s3v/${STS_BUCKET_TO_DELETE}

Head Bucket Should Succeed
    [Arguments]                   ${bucket}  ${profile}=sts
    Execute and checkrc           aws s3api --endpoint-url ${S3G_ENDPOINT_URL} head-bucket --bucket ${bucket} --profile ${profile}  0

Run List Prefix And Delimiter Policy Matrix For Bucket And Api
    [Arguments]                   ${bucket}  ${role_arn}  ${api}
    # Capture baseline (non-STS) behavior using the permanent credentials.  When using STS, it will behave just like
    # non-STS S3 behavior in terms of listing results, with the addition of checking authorization if any s3:prefix
    # was specified in the inline session policy
    Configure AWS Profile         permanent  ${PERMANENT_ACCESS_KEY_ID}  ${PERMANENT_SECRET_KEY}
    ${baseline_no_prefix_no_delimiter} =              List Object Keys Should Succeed  ${bucket}  ${api}  profile=permanent
    ${baseline_userA_slash_prefix_no_delimiter} =     List Object Keys Should Succeed  ${bucket}  ${api}  userA/  profile=permanent
    ${baseline_userA_prefix_no_delimiter} =           List Object Keys Should Succeed  ${bucket}  ${api}  userA  profile=permanent
    ${baseline_no_prefix_slash_delimiter} =           List Object Keys Should Succeed  ${bucket}  ${api}  profile=permanent  delimiter=/
    ${baseline_userA_slash_prefix_slash_delimiter} =  List Object Keys Should Succeed  ${bucket}  ${api}  userA/  profile=permanent  delimiter=/
    ${baseline_userA_prefix_slash_delimiter} =        List Object Keys Should Succeed  ${bucket}  ${api}  userA  profile=permanent  delimiter=/
    ${baseline_userA_userA_prefix_no_delimiter} =     List Object Keys Should Succeed  ${bucket}  ${api}  userA/userA  profile=permanent
    ${baseline_userA_userA_prefix_slash_delimiter} =  List Object Keys Should Succeed  ${bucket}  ${api}  userA/userA  profile=permanent  delimiter=/
    ${baseline_user_prefix_no_delimiter} =            List Object Keys Should Succeed  ${bucket}  ${api}  user  profile=permanent
    ${baseline_user_prefix_slash_delimiter} =         List Object Keys Should Succeed  ${bucket}  ${api}  user  profile=permanent  delimiter=/
    IF                            '${bucket}' == '${ICEBERG_BUCKET_OBS}'
        Assert Listed Keys Should Equal  ${baseline_no_prefix_no_delimiter}  @{ICEBERG_LISTABLE_OBJECT_KEYS_OBS}
        Assert Listed Keys Should Equal  ${baseline_userA_slash_prefix_no_delimiter}  @{ICEBERG_PREFIX_USERA_OBS}
        Assert Listed Keys Should Equal  ${baseline_userA_prefix_no_delimiter}  @{ICEBERG_PREFIX_USERA_STAR_OBS}
        Assert Listed Keys Should Equal  ${baseline_user_prefix_no_delimiter}  @{ICEBERG_PREFIX_USER_OBS}
    ELSE IF                       '${bucket}' == '${ICEBERG_BUCKET_FSO}'
        Assert Listed Keys Should Equal  ${baseline_no_prefix_no_delimiter}  @{ICEBERG_LISTABLE_OBJECT_KEYS_FSO}
        Assert Listed Keys Should Equal  ${baseline_userA_slash_prefix_no_delimiter}  @{ICEBERG_PREFIX_USERA_FSO}
        Assert Listed Keys Should Equal  ${baseline_userA_prefix_no_delimiter}  @{ICEBERG_PREFIX_USERA_STAR_FSO}
        Assert Listed Keys Should Equal  ${baseline_user_prefix_no_delimiter}  @{ICEBERG_PREFIX_USER_FSO}
    END

    # a) IAM session policy with no s3:prefix condition.
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::${bucket}"}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_no_prefix_no_delimiter}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_slash_prefix_no_delimiter}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  delimiter=/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_no_prefix_slash_delimiter}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA/  delimiter=/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_slash_prefix_slash_delimiter}

    # b1) StringEquals without wildcard.
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::${bucket}","Condition":{"StringEquals":{"s3:prefix":"userA/"}}}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_slash_prefix_no_delimiter}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA/  delimiter=/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_slash_prefix_slash_delimiter}
    # If a prefix was authorized in the session policy, but the user did not supply any prefix, verify access denied
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied
    # If a prefix was authorized in the session policy, but the user supplied a different prefix, verify access denied (userA does not match userA/)
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  userA

    # b2) StringEquals with wildcard only, wildcard prefix should be ignored and deny.
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::${bucket}","Condition":{"StringEquals":{"s3:prefix":"userA/*"}}}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  userA/
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  userA/  delimiter=/
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  delimiter=/
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  userA
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  userA  delimiter=/

    # b3) StringEquals mixed values, wildcard entry is ignored but exact entry still works.  Ranger doesn't support literal asterisk matching
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::${bucket}","Condition":{"StringEquals":{"s3:prefix":["userA/","userA/*"]}}}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_slash_prefix_no_delimiter}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA/  delimiter=/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_slash_prefix_slash_delimiter}
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  delimiter=/
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  userA
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  userA  delimiter=/

    # b4) StringEquals without wildcard, deeper prefix with delimiter.
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::${bucket}","Condition":{"StringEquals":{"s3:prefix":"userA/userA"}}}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA/userA  delimiter=/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_userA_prefix_slash_delimiter}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA/userA
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_userA_prefix_no_delimiter}
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  delimiter=/
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  userA
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  userA  delimiter=/

    # c1) StringLike without wildcard.
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::${bucket}","Condition":{"StringLike":{"s3:prefix":"userA/"}}}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_slash_prefix_no_delimiter}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA/  delimiter=/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_slash_prefix_slash_delimiter}
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  delimiter=/
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  userA
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  userA  delimiter=/

    # c2) StringLike with wildcard and slash (userA/* edge case).
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::${bucket}","Condition":{"StringLike":{"s3:prefix":"userA/*"}}}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_slash_prefix_no_delimiter}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA/  delimiter=/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_slash_prefix_slash_delimiter}
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  delimiter=/
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  userA
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  userA  delimiter=/

    # c3) StringLike with wildcard only (userA* edge case).
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::${bucket}","Condition":{"StringLike":{"s3:prefix":"userA*"}}}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_prefix_no_delimiter}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA  delimiter=/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_prefix_slash_delimiter}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_slash_prefix_no_delimiter}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA/  delimiter=/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_slash_prefix_slash_delimiter}
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  delimiter=/

    # c4) StringLike with prefix only (user edge case).
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::${bucket}","Condition":{"StringLike":{"s3:prefix":"user"}}}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  user
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_user_prefix_no_delimiter}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  user  delimiter=/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_user_prefix_slash_delimiter}
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  delimiter=/
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  userA
    List Object Keys Should Fail  ${bucket}  ${api}  AccessDenied  userA  delimiter=/

    # d) No IAM session policy (it should work just like the baseline)
    Assume Role And Configure STS Profile                       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_no_prefix_no_delimiter}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  delimiter=/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_no_prefix_slash_delimiter}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_prefix_no_delimiter}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA  delimiter=/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_prefix_slash_delimiter}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_slash_prefix_no_delimiter}
    ${keys_json} =                List Object Keys Should Succeed  ${bucket}  ${api}  userA/  delimiter=/
    Assert Listed Keys Json Should Equal  ${keys_json}  ${baseline_userA_slash_prefix_slash_delimiter}

Configure STS Profile With Bogus Credential Part
    [Arguments]                   ${bogus_part}
    IF                            '${bogus_part}' == 'accessKeyId'
        Configure STS Profile     bogusAccessKeyId  ${STS_SECRET_KEY}  ${STS_SESSION_TOKEN}
    ELSE IF                       '${bogus_part}' == 'secretKey'
        Configure STS Profile     ${STS_ACCESS_KEY_ID}  bogusSecretKey  ${STS_SESSION_TOKEN}
    ELSE IF                       '${bogus_part}' == 'sessionToken'
        Configure STS Profile     ${STS_ACCESS_KEY_ID}  ${STS_SECRET_KEY}  bogusSessionToken
    END

Verify STS Token Revocation And Post Revocation Assume Role
    [Arguments]                   ${bucket}  ${role_arn}  ${revoker_user}  ${revoker_keytab}
    Assume Role And Configure STS Profile                       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
    Get Object Should Succeed     ${bucket}  ${ICEBERG_BUCKET_TESTFILE}
    Kinit test user               ${revoker_user}               ${revoker_keytab}
    ${output} =                   Execute                       ozone s3 revokeststoken -o ${PERMANENT_ACCESS_KEY_ID} -y ${OM_HA_PARAM}
    Should Contain                ${output}                     STS tokens revoked for originalAccessKeyId
    Get Object Should Fail        ${bucket}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
    Assume Role And Configure STS Profile                       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
    Get Object Should Succeed     ${bucket}  ${ICEBERG_BUCKET_TESTFILE}

*** Test Cases ***
Create User in Ranger
    ${user_json} =                Set Variable                  { "loginId": "${ICEBERG_SVC_CATALOG_USER}", "name": "${ICEBERG_SVC_CATALOG_USER}", "password": "Password123", "firstName": "Iceberg REST", "lastName": "Catalog", "emailAddress": "${ICEBERG_SVC_CATALOG_USER}@example.com", "userRoleList": ["ROLE_USER"], "userPermList": [ { "moduleId": 1, "isAllowed": 1 }, { "moduleId": 3, "isAllowed": 1 }, { "moduleId": 7, "isAllowed": 1 } ] }
    Create Ranger User            ${user_json}

Create All Access Roles in Ranger
    FOR    ${role}    IN    ${ICEBERG_ALL_ACCESS_ROLE_OBS}    ${ICEBERG_ALL_ACCESS_ROLE_FSO}    ${ICEBERG_MULTI_BUCKET_ROLE}
        ${role_json} =            Set Variable                  { "name": "${role}", "description": "Iceberg data all access" }
        Create Ranger Role        ${role_json}
    END

Create Read Only Roles in Ranger
    FOR    ${role}    IN    ${ICEBERG_READ_ONLY_ROLE_OBS}    ${ICEBERG_READ_ONLY_ROLE_FSO}
        ${role_json} =            Set Variable                  { "name": "${role}", "description": "Iceberg data read only" }
        Create Ranger Role        ${role_json}
    END

Create Temp Bucket Access Policies
    # ${STS_TEMP_BUCKET_ROLE} keeps the sts-bucket-* namespace available for the create/delete bucket tests.
    ${role_json} =                Set Variable                  { "name": "${STS_TEMP_BUCKET_ROLE}", "description": "STS temp bucket access" }
    Create Ranger Role            ${role_json}

    Create Ranger Assume Role Policy  ${STS_TEMP_BUCKET_ROLE}   ${ICEBERG_SVC_CATALOG_USER}

    ${bucket_policy} =            Set Variable                  { "isEnabled": true, "service": "dev_ozone", "name": "sts temp bucket access", "policyType": 0, "policyPriority": 0, "isAuditEnabled": true, "resources": { "volume": { "values": [ "s3v" ], "isExcludes": false, "isRecursive": false }, "bucket": { "values": [ "sts-bucket-*" ], "isExcludes": false, "isRecursive": false }, "key": { "values": [ "*" ], "isExcludes": false, "isRecursive": true } }, "policyItems": [ { "accesses": [ { "type": "all", "isAllowed": true } ], "roles": [ "${STS_TEMP_BUCKET_ROLE}" ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${ICEBERG_READ_ONLY_ROLE_OBS}" ], "delegateAdmin": false } ], "serviceType": "ozone", "isDenyAllElse": false }
    Create Ranger Policy          ${bucket_policy}

Create All Access Assume Role Policies
    # This policy gives '${ICEBERG_SVC_CATALOG_USER}' user ASSUME_ROLE permission on each all-access role.
    FOR    ${role}    IN    ${ICEBERG_ALL_ACCESS_ROLE_OBS}    ${ICEBERG_ALL_ACCESS_ROLE_FSO}    ${ICEBERG_MULTI_BUCKET_ROLE}
        Create Ranger Assume Role Policy  ${role}               ${ICEBERG_SVC_CATALOG_USER}
    END

Create Read Only Assume Role Policies
    # This policy gives '${ICEBERG_SVC_CATALOG_USER}' user ASSUME_ROLE permission on each read-only role.
    FOR    ${role}    IN    ${ICEBERG_READ_ONLY_ROLE_OBS}    ${ICEBERG_READ_ONLY_ROLE_FSO}
        Create Ranger Assume Role Policy  ${role}               ${ICEBERG_SVC_CATALOG_USER}
    END

Create Iceberg Volume Access Policy
    # This policy gives all iceberg roles READ,LIST permission on volume s3v.
    # It also gives '${ICEBERG_SVC_CATALOG_USER}' user READ permission on volume s3v.
    ${policy_json} =              Set Variable                  { "isEnabled": true, "service": "dev_ozone", "name": "iceberg volume access", "policyType": 0, "policyPriority": 0, "isAuditEnabled": true, "resources": { "volume": { "values": [ "s3v" ], "isExcludes": false, "isRecursive": false } }, "policyItems": [ { "accesses": [ { "type": "read", "isAllowed": true }, { "type": "list", "isAllowed": true } ], "roles": [ "${ICEBERG_ALL_ACCESS_ROLE_OBS}", "${ICEBERG_ALL_ACCESS_ROLE_FSO}", "${ICEBERG_MULTI_BUCKET_ROLE}", "${STS_TEMP_BUCKET_ROLE}", "${ICEBERG_READ_ONLY_ROLE_OBS}", "${ICEBERG_READ_ONLY_ROLE_FSO}" ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true } ], "users": [ "${ICEBERG_SVC_CATALOG_USER}" ], "delegateAdmin": false } ], "serviceType": "ozone", "isDenyAllElse": false }
    Create Ranger Policy          ${policy_json}

Create Iceberg Bucket Access Policies
    # This loop gives '${ICEBERG_ALL_ACCESS_ROLE_OBS}' ALL permission on '${ICEBERG_BUCKET_OBS}', '${ICEBERG_SVC_CATALOG_USER}' user READ, LIST permission on '${ICEBERG_BUCKET_OBS}' [because hdfs user creates the buckets, we need READ, LIST to get the baseline results], '${ICEBERG_READ_ONLY_ROLE_OBS}' READ permission on '${ICEBERG_BUCKET_OBS}'
    # It also gives '${ICEBERG_ALL_ACCESS_ROLE_FSO}' ALL permission on '${ICEBERG_BUCKET_FSO}', ${ICEBERG_SVC_CATALOG_USER}' user READ, LIST permission on '${ICEBERG_BUCKET_FSO}' [because hdfs user creates the buckets, we need READ, LIST to get the baseline results], '${ICEBERG_READ_ONLY_ROLE_FSO}' READ permission on '${ICEBERG_BUCKET_FSO}'
    FOR    ${bucket}    ${all_access_role}    ${read_only_role}    IN
    ...    ${ICEBERG_BUCKET_OBS}    ${ICEBERG_ALL_ACCESS_ROLE_OBS}    ${ICEBERG_READ_ONLY_ROLE_OBS}
    ...    ${ICEBERG_BUCKET_FSO}    ${ICEBERG_ALL_ACCESS_ROLE_FSO}    ${ICEBERG_READ_ONLY_ROLE_FSO}
        ${policy_json} =          Set Variable                  { "isEnabled": true, "service": "dev_ozone", "name": "iceberg ${bucket} bucket access", "policyType": 0, "policyPriority": 0, "isAuditEnabled": true, "resources": { "volume": { "values": [ "s3v" ], "isExcludes": false, "isRecursive": false }, "bucket": { "values": [ "${bucket}" ], "isExcludes": false, "isRecursive": false } }, "policyItems": [ { "accesses": [ { "type": "all", "isAllowed": true } ], "roles": [ "${all_access_role}" ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true }, { "type": "list", "isAllowed": true } ], "users": [ "${ICEBERG_SVC_CATALOG_USER}" ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${read_only_role}" ], "delegateAdmin": false } ], "serviceType": "ozone", "isDenyAllElse": false }
        Create Ranger Policy      ${policy_json}
    END

Create Iceberg Table Access Policies
    # This loop gives '${ICEBERG_ALL_ACCESS_ROLE_OBS}' ALL permission on '${ICEBERG_BUCKET_OBS}'/* keys, '${ICEBERG_SVC_CATALOG_USER}' user READ permission on '${ICEBERG_BUCKET_OBS}'/* keys [because hdfs user creates the buckets, we need READ to get the baseline results], '${ICEBERG_READ_ONLY_ROLE_OBS}' READ permission on '${ICEBERG_BUCKET_OBS}'/* keys
    # It also gives '${ICEBERG_ALL_ACCESS_ROLE_FSO}' ALL permission on '${ICEBERG_BUCKET_FSO}'/* keys, '${ICEBERG_SVC_CATALOG_USER}' user READ permission on '${ICEBERG_BUCKET_FSO}'/* keys [because hdfs user creates the buckets, we need READ to get the baseline results], '${ICEBERG_READ_ONLY_ROLE_FSO}' READ permission on '${ICEBERG_BUCKET_FSO}'/* keys
    FOR    ${bucket}    ${all_access_role}    ${read_only_role}    IN
    ...    ${ICEBERG_BUCKET_OBS}    ${ICEBERG_ALL_ACCESS_ROLE_OBS}    ${ICEBERG_READ_ONLY_ROLE_OBS}
    ...    ${ICEBERG_BUCKET_FSO}    ${ICEBERG_ALL_ACCESS_ROLE_FSO}    ${ICEBERG_READ_ONLY_ROLE_FSO}
        ${policy_json} =          Set Variable                  { "isEnabled": true, "service": "dev_ozone", "name": "iceberg ${bucket} table access", "policyType": 0, "policyPriority": 0, "isAuditEnabled": true, "resources": { "volume": { "values": [ "s3v" ], "isExcludes": false, "isRecursive": false }, "bucket": { "values": [ "${bucket}" ], "isExcludes": false, "isRecursive": false }, "key": { "values": [ "*" ], "isExcludes": false, "isRecursive": true } }, "policyItems": [ { "accesses": [ { "type": "all", "isAllowed": true } ], "roles": [ "${all_access_role}" ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true } ], "users": [ "${ICEBERG_SVC_CATALOG_USER}" ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${read_only_role}" ], "delegateAdmin": false } ], "serviceType": "ozone", "isDenyAllElse": false }
        Create Ranger Policy      ${policy_json}
    END

Create Iceberg Multi-Bucket Role Policies
    ${bucket_policy} =            Set Variable                  { "isEnabled": true, "service": "dev_ozone", "name": "iceberg multi bucket access", "policyType": 0, "policyPriority": 0, "isAuditEnabled": true, "resources": { "volume": { "values": [ "s3v" ], "isExcludes": false, "isRecursive": false }, "bucket": { "values": [ "${ICEBERG_BUCKET_OBS}", "${ICEBERG_BUCKET_FSO}" ], "isExcludes": false, "isRecursive": false } }, "policyItems": [ { "accesses": [ { "type": "all", "isAllowed": true } ], "roles": [ "${ICEBERG_MULTI_BUCKET_ROLE}" ], "delegateAdmin": false } ], "serviceType": "ozone", "isDenyAllElse": false }
    Create Ranger Policy          ${bucket_policy}
    ${key_policy} =               Set Variable                  { "isEnabled": true, "service": "dev_ozone", "name": "iceberg multi table access", "policyType": 0, "policyPriority": 0, "isAuditEnabled": true, "resources": { "volume": { "values": [ "s3v" ], "isExcludes": false, "isRecursive": false }, "bucket": { "values": [ "${ICEBERG_BUCKET_OBS}", "${ICEBERG_BUCKET_FSO}" ], "isExcludes": false, "isRecursive": false }, "key": { "values": [ "*" ], "isExcludes": false, "isRecursive": true } }, "policyItems": [ { "accesses": [ { "type": "all", "isAllowed": true } ], "roles": [ "${ICEBERG_MULTI_BUCKET_ROLE}" ], "delegateAdmin": false } ], "serviceType": "ozone", "isDenyAllElse": false }
    Create Ranger Policy          ${key_policy}

Create STS Link Bucket Role in Ranger
    ${role_json} =                Set Variable                  { "name": "${STS_LINK_BUCKET_ROLE}", "description": "STS linked bucket authorization regression role" }
    Create Ranger Role            ${role_json}
    Create Ranger Assume Role Policy  ${STS_LINK_BUCKET_ROLE}   ${ICEBERG_SVC_CATALOG_USER}

Create STS Link Bucket Access Policies
    # Grant volume access and linked-bucket bucket/key policies for session-policy scoping.
    # Also grant source-bucket key access on the role so Ranger allows the resolved key path; the STS
    # session policy (linked bucket only) is what this regression exercises.
    ${policy_items} =             Set Variable                  [ { "accesses": [ { "type": "read", "isAllowed": true }, { "type": "list", "isAllowed": true } ], "roles": [ "${STS_LINK_BUCKET_ROLE}" ], "delegateAdmin": false } ]
    Update Ranger Policy Items    iceberg volume access         ${policy_items}
    ${bucket_policy} =            Set Variable                  { "isEnabled": true, "service": "dev_ozone", "name": "sts linked bucket access", "policyType": 0, "policyPriority": 0, "isAuditEnabled": true, "resources": { "volume": { "values": [ "s3v" ], "isExcludes": false, "isRecursive": false }, "bucket": { "values": [ "${STS_LINK_BUCKET_LINKED}" ], "isExcludes": false, "isRecursive": false } }, "policyItems": [ { "accesses": [ { "type": "all", "isAllowed": true } ], "roles": [ "${STS_LINK_BUCKET_ROLE}" ], "delegateAdmin": false } ], "serviceType": "ozone", "isDenyAllElse": false }
    Create Ranger Policy          ${bucket_policy}
    ${key_policy} =               Set Variable                  { "isEnabled": true, "service": "dev_ozone", "name": "sts linked bucket table access", "policyType": 0, "policyPriority": 0, "isAuditEnabled": true, "resources": { "volume": { "values": [ "s3v" ], "isExcludes": false, "isRecursive": false }, "bucket": { "values": [ "${STS_LINK_BUCKET_LINKED}" ], "isExcludes": false, "isRecursive": false }, "key": { "values": [ "*" ], "isExcludes": false, "isRecursive": true } }, "policyItems": [ { "accesses": [ { "type": "all", "isAllowed": true } ], "roles": [ "${STS_LINK_BUCKET_ROLE}" ], "delegateAdmin": false } ], "serviceType": "ozone", "isDenyAllElse": false }
    Create Ranger Policy          ${key_policy}
    ${source_key_policy} =        Set Variable                  { "isEnabled": true, "service": "dev_ozone", "name": "sts linked bucket source table access", "policyType": 0, "policyPriority": 0, "isAuditEnabled": true, "resources": { "volume": { "values": [ "s3v" ], "isExcludes": false, "isRecursive": false }, "bucket": { "values": [ "${STS_LINK_BUCKET_SOURCE}" ], "isExcludes": false, "isRecursive": false }, "key": { "values": [ "*" ], "isExcludes": false, "isRecursive": true } }, "policyItems": [ { "accesses": [ { "type": "all", "isAllowed": true } ], "roles": [ "${STS_LINK_BUCKET_ROLE}" ], "delegateAdmin": false } ], "serviceType": "ozone", "isDenyAllElse": false }
    Create Ranger Policy          ${source_key_policy}
    ${chain_bucket_policy} =      Set Variable                  { "isEnabled": true, "service": "dev_ozone", "name": "sts chained link bucket access", "policyType": 0, "policyPriority": 0, "isAuditEnabled": true, "resources": { "volume": { "values": [ "s3v" ], "isExcludes": false, "isRecursive": false }, "bucket": { "values": [ "${STS_LINK_BUCKET_CHAIN_FINAL}", "${STS_LINK_BUCKET_CHAIN_INTERMEDIATE}" ], "isExcludes": false, "isRecursive": false } }, "policyItems": [ { "accesses": [ { "type": "all", "isAllowed": true } ], "roles": [ "${STS_LINK_BUCKET_ROLE}" ], "delegateAdmin": false } ], "serviceType": "ozone", "isDenyAllElse": false }
    Create Ranger Policy          ${chain_bucket_policy}
    ${chain_key_policy} =         Set Variable                  { "isEnabled": true, "service": "dev_ozone", "name": "sts chained link bucket table access", "policyType": 0, "policyPriority": 0, "isAuditEnabled": true, "resources": { "volume": { "values": [ "s3v" ], "isExcludes": false, "isRecursive": false }, "bucket": { "values": [ "${STS_LINK_BUCKET_CHAIN_FINAL}" ], "isExcludes": false, "isRecursive": false }, "key": { "values": [ "*" ], "isExcludes": false, "isRecursive": true } }, "policyItems": [ { "accesses": [ { "type": "all", "isAllowed": true } ], "roles": [ "${STS_LINK_BUCKET_ROLE}" ], "delegateAdmin": false } ], "serviceType": "ozone", "isDenyAllElse": false }
    Create Ranger Policy          ${chain_key_policy}
    ${chain_source_key_policy} =  Set Variable                  { "isEnabled": true, "service": "dev_ozone", "name": "sts chained link bucket source table access", "policyType": 0, "policyPriority": 0, "isAuditEnabled": true, "resources": { "volume": { "values": [ "s3v" ], "isExcludes": false, "isRecursive": false }, "bucket": { "values": [ "${STS_LINK_BUCKET_CHAIN_SOURCE}" ], "isExcludes": false, "isRecursive": false }, "key": { "values": [ "*" ], "isExcludes": false, "isRecursive": true } }, "policyItems": [ { "accesses": [ { "type": "all", "isAllowed": true } ], "roles": [ "${STS_LINK_BUCKET_ROLE}" ], "delegateAdmin": false } ], "serviceType": "ozone", "isDenyAllElse": false }
    Create Ranger Policy          ${chain_source_key_policy}
    Refresh Ranger Policy Cache

Create Partial Access Roles in Ranger
    FOR    ${role}    IN    ${PARTIAL_LIST_ALL_BUCKETS_VOL_READ_ROLE}    ${PARTIAL_LIST_ALL_BUCKETS_VOL_LIST_ROLE}    ${PARTIAL_BUCKET_READ_ROLE}    ${PARTIAL_BUCKET_READ_UPLOAD_PREFIX_ROLE}    ${PARTIAL_BUCKET_LIST_ROLE}    ${PARTIAL_BUCKET_WRITE_ROLE}    ${PARTIAL_BUCKET_READ_ACL_ROLE}    ${PARTIAL_PUT_OBJECT_KEY_CREATE_ROLE}    ${PARTIAL_PUT_OBJECT_KEY_WRITE_ROLE}
        ${role_json} =            Set Variable                  { "name": "${role}", "description": "Partial access role" }
        Create Ranger Role        ${role_json}
    END

Create Partial Access Assume Role Policies
    FOR    ${role}    IN    ${PARTIAL_LIST_ALL_BUCKETS_VOL_READ_ROLE}    ${PARTIAL_LIST_ALL_BUCKETS_VOL_LIST_ROLE}    ${PARTIAL_BUCKET_READ_ROLE}    ${PARTIAL_BUCKET_READ_UPLOAD_PREFIX_ROLE}    ${PARTIAL_BUCKET_LIST_ROLE}    ${PARTIAL_BUCKET_WRITE_ROLE}    ${PARTIAL_BUCKET_READ_ACL_ROLE}    ${PARTIAL_PUT_OBJECT_KEY_CREATE_ROLE}    ${PARTIAL_PUT_OBJECT_KEY_WRITE_ROLE}
        Create Ranger Assume Role Policy  ${role}              ${ICEBERG_SVC_CATALOG_USER}
    END

Create Partial Access Volume Policies
    # Append partial-role items to existing "iceberg volume access" policy to avoid duplicate resourceSignature conflicts.
    ${policy_items} =             Set Variable                  [ { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${PARTIAL_LIST_ALL_BUCKETS_VOL_READ_ROLE}" ], "delegateAdmin": false }, { "accesses": [ { "type": "list", "isAllowed": true } ], "roles": [ "${PARTIAL_LIST_ALL_BUCKETS_VOL_LIST_ROLE}" ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${PARTIAL_BUCKET_READ_ROLE}", "${PARTIAL_BUCKET_READ_UPLOAD_PREFIX_ROLE}", "${PARTIAL_BUCKET_LIST_ROLE}", "${PARTIAL_BUCKET_WRITE_ROLE}", "${PARTIAL_BUCKET_READ_ACL_ROLE}", "${PARTIAL_PUT_OBJECT_KEY_CREATE_ROLE}", "${PARTIAL_PUT_OBJECT_KEY_WRITE_ROLE}" ], "delegateAdmin": false } ]
    Update Ranger Policy Items    iceberg volume access         ${policy_items}

Create Partial Access Bucket Policies
    # Append partial-role items to existing "iceberg ${ICEBERG_BUCKET_OBS} bucket access" policy.
    ${policy_items} =             Set Variable                  [ { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${PARTIAL_BUCKET_READ_ROLE}" ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${PARTIAL_BUCKET_READ_UPLOAD_PREFIX_ROLE}" ], "delegateAdmin": false }, { "accesses": [ { "type": "list", "isAllowed": true } ], "roles": [ "${PARTIAL_BUCKET_LIST_ROLE}" ], "delegateAdmin": false }, { "accesses": [ { "type": "write", "isAllowed": true } ], "roles": [ "${PARTIAL_BUCKET_WRITE_ROLE}" ], "delegateAdmin": false }, { "accesses": [ { "type": "read_acl", "isAllowed": true } ], "roles": [ "${PARTIAL_BUCKET_READ_ACL_ROLE}" ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${PARTIAL_PUT_OBJECT_KEY_CREATE_ROLE}", "${PARTIAL_PUT_OBJECT_KEY_WRITE_ROLE}" ], "delegateAdmin": false } ]
    Update Ranger Policy Items    iceberg ${ICEBERG_BUCKET_OBS} bucket access  ${policy_items}

Create Partial Access Table Policies
    # Append partial-role items to existing "iceberg ${ICEBERG_BUCKET_OBS} table access" policy.
    ${policy_items} =             Set Variable                  [ { "accesses": [ { "type": "list", "isAllowed": true } ], "roles": [ "${PARTIAL_BUCKET_READ_ROLE}", "${PARTIAL_BUCKET_LIST_ROLE}" ], "delegateAdmin": false }, { "accesses": [ { "type": "create", "isAllowed": true } ], "roles": [ "${PARTIAL_PUT_OBJECT_KEY_CREATE_ROLE}" ], "delegateAdmin": false }, { "accesses": [ { "type": "write", "isAllowed": true } ], "roles": [ "${PARTIAL_PUT_OBJECT_KEY_WRITE_ROLE}" ], "delegateAdmin": false } ]
    Update Ranger Policy Items    iceberg ${ICEBERG_BUCKET_OBS} table access  ${policy_items}
    # One-off policy for Negative A in "STS session policy ListBucket must require bucket READ and LIST":
    # Grant LIST on key prefix "upload*" (not "*") so it doesn't implicitly satisfy bucket-level LIST in Ranger matching.
    ${upload_prefix_policy} =      Set Variable                  { "isEnabled": true, "service": "dev_ozone", "name": "iceberg ${ICEBERG_BUCKET_OBS} upload prefix list", "policyType": 0, "policyPriority": 0, "isAuditEnabled": true, "resources": { "volume": { "values": [ "s3v" ], "isExcludes": false, "isRecursive": false }, "bucket": { "values": [ "${ICEBERG_BUCKET_OBS}" ], "isExcludes": false, "isRecursive": false }, "key": { "values": [ "upload*" ], "isExcludes": false, "isRecursive": true } }, "policyItems": [ { "accesses": [ { "type": "list", "isAllowed": true } ], "roles": [ "${PARTIAL_BUCKET_READ_UPLOAD_PREFIX_ROLE}" ], "delegateAdmin": false } ], "serviceType": "ozone", "isDenyAllElse": false }
    Create Ranger Policy          ${upload_prefix_policy}

Create Action Matches Roles in Ranger
    FOR    ${role}    IN    ${ACTION_MATCHES_PUTOBJECT_READ_ROLE}    ${ACTION_MATCHES_PUTOBJECT_CREATE_WRITE_ROLE}    ${ACTION_MATCHES_GETOBJECT_PUTOBJECT_ROLE}    ${ACTION_MATCHES_UPLOADPARTCOPY_EXPECTED_OWNER_ROLE}    ${ACTION_MATCHES_GET_STAR_READ_ROLE}
        ${role_json} =            Set Variable                  { "name": "${role}", "description": "Action-matches scoped role" }
        Create Ranger Role        ${role_json}
    END

Create Action Matches Assume Role Policies
    FOR    ${role}    IN    ${ACTION_MATCHES_PUTOBJECT_READ_ROLE}    ${ACTION_MATCHES_PUTOBJECT_CREATE_WRITE_ROLE}    ${ACTION_MATCHES_GETOBJECT_PUTOBJECT_ROLE}    ${ACTION_MATCHES_UPLOADPARTCOPY_EXPECTED_OWNER_ROLE}    ${ACTION_MATCHES_GET_STAR_READ_ROLE}
        Create Ranger Assume Role Policy  ${role}              ${ICEBERG_SVC_CATALOG_USER}
    END

Create Action Matches Volume Policies
    # Apply action-matches conditions at volume level so READ is scoped to the intended S3 action.
    ${policy_items} =             Set Variable                  [ { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${ACTION_MATCHES_PUTOBJECT_READ_ROLE}" ], "conditions": [ { "type": "action-matches", "values": [ "PutObject" ] } ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${ACTION_MATCHES_PUTOBJECT_CREATE_WRITE_ROLE}" ], "conditions": [ { "type": "action-matches", "values": [ "PutObject" ] } ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${ACTION_MATCHES_GETOBJECT_PUTOBJECT_ROLE}" ], "conditions": [ { "type": "action-matches", "values": [ "GetObject", "PutObject" ] } ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${ACTION_MATCHES_UPLOADPARTCOPY_EXPECTED_OWNER_ROLE}" ], "conditions": [ { "type": "action-matches", "values": [ "GetObject", "PutObject" ] } ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${ACTION_MATCHES_GET_STAR_READ_ROLE}" ], "conditions": [ { "type": "action-matches", "values": [ "Get*" ] } ], "delegateAdmin": false } ]
    Update Ranger Policy Items    iceberg volume access         ${policy_items}

Create Action Matches Bucket Policies
    ${policy_items} =             Set Variable                  [ { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${ACTION_MATCHES_PUTOBJECT_READ_ROLE}" ], "conditions": [ { "type": "action-matches", "values": [ "PutObject" ] } ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${ACTION_MATCHES_PUTOBJECT_CREATE_WRITE_ROLE}" ], "conditions": [ { "type": "action-matches", "values": [ "PutObject" ] } ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${ACTION_MATCHES_GETOBJECT_PUTOBJECT_ROLE}" ], "conditions": [ { "type": "action-matches", "values": [ "GetObject", "PutObject" ] } ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${ACTION_MATCHES_UPLOADPARTCOPY_EXPECTED_OWNER_ROLE}" ], "conditions": [ { "type": "action-matches", "values": [ "GetObject", "PutObject" ] } ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${ACTION_MATCHES_GET_STAR_READ_ROLE}" ], "conditions": [ { "type": "action-matches", "values": [ "Get*" ] } ], "delegateAdmin": false } ]
    Update Ranger Policy Items    iceberg ${ICEBERG_BUCKET_OBS} bucket access  ${policy_items}

Create Action Matches Table Policies
    # READ with action-matches=PutObject must not authorize PutObject; CREATE+WRITE with action-matches=PutObject must only authorize PutObject.
    # READ+CREATE+WRITE with action-matches=GetObject and PutObject supports UploadPartCopy source read and destination write.
    # READ with action-matches=Get* must authorize GetObject but not PutObject.
    ${policy_items} =             Set Variable                  [ { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${ACTION_MATCHES_PUTOBJECT_READ_ROLE}" ], "conditions": [ { "type": "action-matches", "values": [ "PutObject" ] } ], "delegateAdmin": false }, { "accesses": [ { "type": "create", "isAllowed": true }, { "type": "write", "isAllowed": true } ], "roles": [ "${ACTION_MATCHES_PUTOBJECT_CREATE_WRITE_ROLE}" ], "conditions": [ { "type": "action-matches", "values": [ "PutObject" ] } ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true }, { "type": "create", "isAllowed": true }, { "type": "write", "isAllowed": true } ], "roles": [ "${ACTION_MATCHES_GETOBJECT_PUTOBJECT_ROLE}" ], "conditions": [ { "type": "action-matches", "values": [ "GetObject", "PutObject" ] } ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true }, { "type": "create", "isAllowed": true }, { "type": "write", "isAllowed": true } ], "roles": [ "${ACTION_MATCHES_UPLOADPARTCOPY_EXPECTED_OWNER_ROLE}" ], "conditions": [ { "type": "action-matches", "values": [ "GetObject", "PutObject" ] } ], "delegateAdmin": false }, { "accesses": [ { "type": "read", "isAllowed": true } ], "roles": [ "${ACTION_MATCHES_GET_STAR_READ_ROLE}" ], "conditions": [ { "type": "action-matches", "values": [ "Get*" ] } ], "delegateAdmin": false } ]
    Update Ranger Policy Items    iceberg ${ICEBERG_BUCKET_OBS} table access  ${policy_items}

Get S3 Credentials for Service Catalog Principal, Create Iceberg Buckets, and Upload Files
    Kinit test user               ${ICEBERG_SVC_CATALOG_USER}   ${ICEBERG_SVC_CATALOG_USER}.keytab

    # Waiting for Ranger policy cache refresh - ${ICEBERG_SVC_CATALOG_USER} needs to be able to read s3v volume
    Wait Until Keyword Succeeds    30s    1s                    Execute    ozone sh volume info s3v

    ${output} =                   Execute                       ozone s3 getsecret
    ${accessKeyId} =              Get Regexp Matches            ${output}     (?<=awsAccessKey=).*
    ${secretKey} =                Get Regexp Matches            ${output}     (?<=awsSecret=).*
    ${accessKeyId} =              Set Variable                  ${accessKeyId[0]}
    ${secretKey} =                Set Variable                  ${secretKey[0]}
    Set Global Variable           ${PERMANENT_ACCESS_KEY_ID}    ${accessKeyId}
    Set Global Variable           ${PERMANENT_SECRET_KEY}       ${secretKey}

    # Short-lived STS credential (stored until the expired-token S3 API test runs later in the suite)
    Assume Role And Store Expired STS Token Credentials         perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}

    # Create buckets as a different user so the permanent credential principal isn't the bucket owner.
    # Otherwise Ranger's default owner privileges can mask missing READ/LIST permissions in STS tests.
    # Populate the buckets as this user as well.
    Kinit test user               hdfs                          hdfs.keytab
    Setup Test Data

Assume Role for Limited-Scope Token
    # All access role is limited to read-only via session policy
    FOR    ${bucket}    ${role_arn}    IN
    ...    ${ICEBERG_BUCKET_OBS}    ${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ...    ${ICEBERG_BUCKET_FSO}    ${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
        ${session_policy} =       Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::${bucket}/*"}]}
        Assume Role And Configure STS Profile                   policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
        ${bucketSuffix} =         Generate Random String        8   [LOWER]
        ${tmp_bucket} =           Set Variable                  sts-bucket-${bucketSuffix}
        Create Bucket Should Fail  ${tmp_bucket}
        Get Object Should Succeed  ${bucket}  ${ICEBERG_BUCKET_TESTFILE}
        Put Object Should Fail    ${bucket}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
    END

Assume Role for Role-Scoped Token
    # Create token with full permissions of all access role
    FOR    ${bucket}    ${role_arn}    IN
    ...    ${ICEBERG_BUCKET_OBS}    ${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ...    ${ICEBERG_BUCKET_FSO}    ${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
        Assume Role And Configure STS Profile                   perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
        ${bucketSuffix} =         Generate Random String        8   [LOWER]
        ${tmp_bucket} =           Set Variable                  sts-bucket-${bucketSuffix}
        Create Bucket Should Fail  ${tmp_bucket}
        Get Object Should Succeed  ${bucket}  ${ICEBERG_BUCKET_TESTFILE}
        Put Object Should Succeed  ${bucket}  ${ICEBERG_BUCKET_TESTFILE}
    END

Assume Role with Invalid Action in Session Policy
    # s3:InvalidAction in the session policy is not valid => no access is given to the token
    FOR    ${bucket}    ${role_arn}    IN
    ...    ${ICEBERG_BUCKET_OBS}    ${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ...    ${ICEBERG_BUCKET_FSO}    ${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
        ${session_policy} =       Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:InvalidAction","Resource":"arn:aws:s3:::${bucket}/*"}]}
        Assume Role And Configure STS Profile                   policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
        Get Object Should Fail    ${bucket}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
        Put Object Should Fail    ${bucket}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
    END

Assume Role with Mismatched Action and Resource in Session Policy
    # s3:GetObject is for object resources but the Resource "arn:aws:s3:::bucket" is a bucket resource => no access is given to the token
    FOR    ${bucket}    ${role_arn}    IN
    ...    ${ICEBERG_BUCKET_OBS}    ${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ...    ${ICEBERG_BUCKET_FSO}    ${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
        ${session_policy} =       Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::${bucket}"}]}
        Assume Role And Configure STS Profile                   policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
        Get Object Should Fail    ${bucket}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
        Put Object Should Fail    ${bucket}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
    END

Assume Role with Elevated Access in Session Policy Should Fail
    # Assume read-only role but try to grant write access in session policy - this should not be allowed => no access given to the token
    FOR    ${bucket}    ${read_only_role_arn}    IN
    ...    ${ICEBERG_BUCKET_OBS}    ${READ_ONLY_ROLE_OBS_ARN} 
    ...    ${ICEBERG_BUCKET_FSO}    ${READ_ONLY_ROLE_FSO_ARN} 
        ${session_policy} =       Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${bucket}/*"}]}
        Assume Role And Configure STS Profile                   policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${read_only_role_arn}
        Get Object Should Fail    ${bucket}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
        Put Object Should Fail    ${bucket}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
    END

Assume Role with Malformed Session Policy JSON Should Fail
    ${session_policy} =           Set Variable                  {"ThisIsMalformed"}
    FOR    ${role_arn}    IN    ${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}    ${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
        Assume Role Should Fail   perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  policy_json=${session_policy}  expected_error=MalformedPolicyDocument  expected_http_code=400  role_arn=${role_arn}
    END

Assume Role with Unsupported Condition Operator in Session Policy Should Fail
    # StringNotEqualsIgnoreCase is currently unsupported
    FOR    ${bucket}    ${role_arn}    IN
    ...    ${ICEBERG_BUCKET_OBS}    ${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ...    ${ICEBERG_BUCKET_FSO}    ${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
        ${session_policy} =       Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::${bucket}/*","Condition":{"StringNotEqualsIgnoreCase":{"s3:prefix":"my_table/*"}}}]}
        Assume Role Should Fail   perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  policy_json=${session_policy}  expected_error=UnsupportedOperation  expected_http_code=501  role_arn=${role_arn}
    END

Assume Role with GetObject in Session Policy Using s3:prefix Should Fail
    FOR    ${bucket}    ${role_arn}    IN
    ...    ${ICEBERG_BUCKET_OBS}    ${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ...    ${ICEBERG_BUCKET_FSO}    ${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
        ${session_policy} =       Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::${bucket}/*","Condition":{"StringLike":{"s3:prefix":"file1*"}}}]}
        Assume Role And Configure STS Profile                   policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
        Get Object Should Fail    ${bucket}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
    END

Assume Role with GetObject in Session Policy Should Not Allow List Buckets
    FOR    ${bucket}    ${role_arn}    IN
    ...    ${ICEBERG_BUCKET_OBS}    ${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ...    ${ICEBERG_BUCKET_FSO}    ${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
        ${session_policy} =       Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::${bucket}/*"}]}
        Assume Role And Configure STS Profile                   policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
        List Object Keys Should Fail  ${bucket}  list-objects  AccessDenied
        List Object Keys Should Fail  ${bucket}  list-objects-v2  AccessDenied
    END

STS Token with Bogus Credential Part Should Fail
    # If two of the three STS credential components are valid and one is bogus, the token must not give any access
    FOR    ${bucket}    ${role_arn}    IN
    ...    ${ICEBERG_BUCKET_OBS}    ${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ...    ${ICEBERG_BUCKET_FSO}    ${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
        Assume Role And Get Temporary Credentials               perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
        FOR    ${bogus_part}    IN    accessKeyId    secretKey    sessionToken
            Configure STS Profile With Bogus Credential Part     ${bogus_part}
            ${bucketSuffix} =     Generate Random String         8   [LOWER]
            ${tmp_bucket} =       Set Variable                   sts-bucket-${bucketSuffix}
            Create Bucket Should Fail  ${tmp_bucket}
            Get Object Should Fail    ${bucket}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
            Put Object Should Fail    ${bucket}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
        END
    END

Assume Role Without Ranger Permission Should Fail
    # A user who doesn't have assume role permission in Ranger should not be able to invoke the api
    Kinit test user               ${TEST_USER_NON_ADMIN}        ${TEST_USER_NON_ADMIN}.keytab

    ${output} =                   Execute                       ozone s3 getsecret
    ${accessKeyId} =              Get Regexp Matches            ${output}     (?<=awsAccessKey=).*
    ${secretKey} =                Get Regexp Matches            ${output}     (?<=awsSecret=).*
    ${accessKeyId} =              Set Variable                  ${accessKeyId[0]}
    ${secretKey} =                Set Variable                  ${secretKey[0]}

    FOR    ${role_arn}    IN    ${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}    ${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
        Assume Role Should Fail   perm_access_key_id=${accessKeyId}  perm_secret_key=${secretKey}  expected_error=AccessDenied  role_arn=${role_arn}
    END

Assume Role With Incorrect Permanent Credentials Should Fail
    Kinit test user               ${ICEBERG_SVC_CATALOG_USER}   ${ICEBERG_SVC_CATALOG_USER}.keytab

    FOR    ${role_arn}    IN    ${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}    ${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
        Assume Role Should Fail   perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=InvalidSecretKey  expected_error=InvalidClientTokenId  role_arn=${role_arn}
    END

STS Token with Presigned URL
    FOR    ${bucket}    ${role_arn}    IN
    ...    ${ICEBERG_BUCKET_OBS}    ${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ...    ${ICEBERG_BUCKET_FSO}    ${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
        Assume Role And Configure STS Profile                   perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
        ${presigned_url} =        Execute                       aws s3 presign s3://${bucket}/${ICEBERG_BUCKET_TESTFILE} --endpoint-url ${S3G_ENDPOINT_URL} --profile sts
        Should Contain            ${presigned_url}              X-Amz-Algorithm=AWS4-HMAC-SHA256
        Should Contain            ${presigned_url}              X-Amz-Security-Token=
        ${output} =               Execute                       curl -v '${presigned_url}'
        Should Contain            ${output}                     HTTP/1.1 200 OK
    END

Verify Token Revocation via CLI
    FOR    ${bucket}    ${role_arn}    IN
    ...    ${ICEBERG_BUCKET_OBS}    ${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ...    ${ICEBERG_BUCKET_FSO}    ${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
        # Owner of the original access key can revoke the STS token.
        Verify STS Token Revocation And Post Revocation Assume Role  ${bucket}  ${role_arn}  ${ICEBERG_SVC_CATALOG_USER}  ${ICEBERG_SVC_CATALOG_USER}.keytab
        # S3 admin can also revoke an STS token owned by another user.
        Verify STS Token Revocation And Post Revocation Assume Role  ${bucket}  ${role_arn}  ${TEST_USER_ADMIN}  ${TEST_USER_ADMIN}.keytab
    END

Non-Admin Cannot Revoke STS Token
    FOR    ${role_arn}    IN    ${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}    ${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
        # Create a token first.
        Assume Role And Get Temporary Credentials               perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}

        # Kinit as non-admin user.
        Kinit test user           ${TEST_USER_NON_ADMIN}        ${TEST_USER_NON_ADMIN}.keytab

        # Try to revoke - should give USER_MISMATCH error.
        ${output} =               Execute And Ignore Error      ozone s3 revokeststoken -o ${PERMANENT_ACCESS_KEY_ID} -y ${OM_HA_PARAM}
        Should Contain            ${output}                     USER_MISMATCH
    END

Revoke STS Token Should Fail For Unknown Original Access Key Id
    # Revoking a bogus originalAccessKeyId must fail before writing to the revocation table.
    Kinit test user               ${TEST_USER_ADMIN}            ${TEST_USER_ADMIN}.keytab
    ${output} =                   Execute And Ignore Error      ozone s3 revokeststoken -o bogus-original-access-key-id -y ${OM_HA_PARAM}
    Should Contain                ${output}                     ACCESS_ID_NOT_FOUND
    Should Contain                ${output}                     does not exist

List Objects V1 and V2 IAM Session Policy Matrix for OBS and FSO
    Kinit test user               ${ICEBERG_SVC_CATALOG_USER}   ${ICEBERG_SVC_CATALOG_USER}.keytab

    FOR    ${bucket}    ${role_arn}    IN
    ...    ${ICEBERG_BUCKET_OBS}    ${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ...    ${ICEBERG_BUCKET_FSO}    ${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
        FOR    ${api}    IN    list-objects    list-objects-v2
            Run List Prefix And Delimiter Policy Matrix For Bucket And Api    ${bucket}  ${role_arn}  ${api}
        END
    END

List Objects V2 With STS Filters A Leading Slash Prefix In OBS
    Kinit test user               ${ICEBERG_SVC_CATALOG_USER}   ${ICEBERG_SVC_CATALOG_USER}.keytab
    Assume Role And Configure STS Profile                       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${bucket} =                   Set Variable                  ${ICEBERG_BUCKET_OBS}
    ${body} =                     Set Variable                  ${TEMP_DIR}/iceberg-test-content
    @{keys} =                     Create List                   /secret-note  /secret/a  /zebra  /zebra-dir/a
    TRY
        FOR    ${key}    IN    @{keys}
            Put Object Should Succeed  ${bucket}  ${key}  ${body}
        END
        ${session_policy} =       Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::${bucket}","Condition":{"StringEquals":{"s3:prefix":"/secret"}}}]}
        Assume Role And Get Temporary Credentials               policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
        Configure AWS Profile     sts-list-prefix  ${STS_ACCESS_KEY_ID}  ${STS_SECRET_KEY}  ${STS_SESSION_TOKEN}
        # The siblings sort after the initial matching key and are candidates in the shallow listing.
        ${output} =               Execute and checkrc           aws s3api --endpoint-url ${S3G_ENDPOINT_URL} list-objects-v2 --bucket ${bucket} --prefix /secret --delimiter / --output json --profile sts-list-prefix  0
        ${contents} =             Execute                       echo '${output}' | jq -c '[.Contents[].Key]'
        ${prefixes} =             Execute                       echo '${output}' | jq -c '[.CommonPrefixes[].Prefix]'
        Assert Listed Keys Should Equal                         ${contents}  /secret-note
        Assert Listed Keys Should Equal                         ${prefixes}  /secret/
    FINALLY
        FOR    ${key}    IN    @{keys}
            Execute and checkrc   aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-object --bucket ${bucket} --key ${key} --profile sts  0
        END
    END

Assume Role Request With Oversized Payload Should Fail
    ${large_policy} =             Generate Oversized Session Policy
    Assume Role Should Fail       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  policy_json=${large_policy}  expected_error=PayloadTooLarge  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}

Doubled STS Session Token Must Fail
    # Concatenating a valid session token with itself must be rejected as non-canonical.
    Assume Role And Get Temporary Credentials                   perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${doubled_token} =            Catenate                      SEPARATOR=  ${STS_SESSION_TOKEN}  ${STS_SESSION_TOKEN}
    Configure STS Profile                                       ${STS_ACCESS_KEY_ID}  ${STS_SECRET_KEY}  ${doubled_token}
    Get Object Should Fail      ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
    Put Object Should Fail      ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied

Tampered STS Token Service, Policy, or Signature Must Fail
    # Taking valid STS session token and mutating different parts of it must render it unusable
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/*"}]}
    Assume Role And Get Temporary Credentials                   policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${token_with_service_tamper} =  Mutate STS Session Token    ${STS_SESSION_TOKEN}  service
    Configure STS Profile                                       ${STS_ACCESS_KEY_ID}  ${STS_SECRET_KEY}  ${token_with_service_tamper}
    Get Object Should Fail      ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
    Put Object Should Fail      ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied

    ${token_with_policy_tamper} =  Mutate STS Session Token     ${STS_SESSION_TOKEN}  session_policy
    Configure STS Profile                                       ${STS_ACCESS_KEY_ID}  ${STS_SECRET_KEY}  ${token_with_policy_tamper}
    Get Object Should Fail      ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
    Put Object Should Fail      ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied

    ${token_with_signature_tamper} =  Mutate STS Session Token  ${STS_SESSION_TOKEN}  signature
    Configure STS Profile                                       ${STS_ACCESS_KEY_ID}  ${STS_SECRET_KEY}  ${token_with_signature_tamper}
    Get Object Should Fail      ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
    Put Object Should Fail      ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied

    # Exercise malformed token decoding with incorrect token structure. Unlike the earlier
    # bogusSessionToken credential-part check, this literal decodes to a negative Writable
    # length and covers unchecked decoder failures such as NegativeArraySizeException.
    Configure STS Profile                                       ${STS_ACCESS_KEY_ID}  ${STS_SECRET_KEY}  not-a-valid-token
    Get Object Should Fail      ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
    Put Object Should Fail      ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied

Assume Role Session Policy With Multiple Buckets Should Access All Buckets
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/*"},{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_FSO}/*"}]}
    Assume Role And Get Temporary Credentials                   policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_MULTI_BUCKET_ROLE_ARN}
    Configure STS Profile         ${STS_ACCESS_KEY_ID}  ${STS_SECRET_KEY}  ${STS_SESSION_TOKEN}
    Get Object Should Succeed     ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}
    Get Object Should Succeed     ${ICEBERG_BUCKET_FSO}  ${ICEBERG_BUCKET_TESTFILE}
    Put Object Should Fail        ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
    Put Object Should Fail        ${ICEBERG_BUCKET_FSO}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied

Assume Role Session Policy With Wildcard Bucket Should Work
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::iceberg-*/*"}]}
    Assume Role And Get Temporary Credentials                   policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_MULTI_BUCKET_ROLE_ARN}
    Configure STS Profile         ${STS_ACCESS_KEY_ID}  ${STS_SECRET_KEY}  ${STS_SESSION_TOKEN}
    Get Object Should Succeed     ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}
    Get Object Should Succeed     ${ICEBERG_BUCKET_FSO}  ${ICEBERG_BUCKET_TESTFILE}
    Put Object Should Fail        ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied

Assume Role Without Duration Should Default To One Hour
    # The Assume Role and Get Temporary Credentials keyword has a check for default expiration of 3600 seconds (i.e. one hour) if duration is not supplied, which it is not supplied here
    Assume Role And Get Temporary Credentials                   perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}  duration_seconds=${EMPTY}
    Configure STS Profile         ${STS_ACCESS_KEY_ID}  ${STS_SECRET_KEY}  ${STS_SESSION_TOKEN}
    Get Object Should Succeed     ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}

Assume Role Should Fail For Invalid Sts Endpoint Path
    Assume Role Should Fail       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  expected_error=ValidationError  expected_http_code=400  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}  sts_endpoint_url=${STS_ENDPOINT_URL}/sts
    Assume Role Should Fail       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  expected_error=ValidationError  expected_http_code=400  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}  sts_endpoint_url=${STS_ENDPOINT_URL}/invalidEndpoint

Assume Role Should Fail For Too Short Role Arn
    Assume Role Should Fail Using Curl  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  expected_error=ValidationError  expected_http_code=400  role_arn=a

Assume Role Should Fail For Too Short Role Session Name
    Assume Role Should Fail Using Curl  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  expected_error=ValidationError  expected_http_code=400  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}  role_session_name=a

Assume Role Should Fail For Invalid Duration
    # AWS CLI rejects out-of-range DurationSeconds before the request is sent, so use curl.
    # The minimum is 5 seconds (not the AWS default of 900) because ozonesecure-ha sets ozone.s3g.sts.test.min.duration.seconds=5.
    Assume Role Should Fail Using Curl  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  expected_error=ValidationError  expected_http_code=400  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}  duration_seconds=4  expected_message=DurationSeconds must be a number between 5 and 43200 seconds
    Assume Role Should Fail Using Curl  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  expected_error=ValidationError  expected_http_code=400  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}  duration_seconds=43201  expected_message=DurationSeconds must be a number between 5 and 43200 seconds
    # Check duration that overflows integer as well
    Assume Role Should Fail Using Curl  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  expected_error=ValidationError  expected_http_code=400  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}  duration_seconds=43200100000  expected_message=DurationSeconds must be a number between 5 and 43200 seconds
    # Whitespace-only DurationSeconds must be rejected
    Assume Role Should Fail Using Curl  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  expected_error=ValidationError  expected_http_code=400  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}  duration_seconds=${SPACE}${SPACE}${SPACE}${SPACE}${SPACE}  expected_message=DurationSeconds must be a number between 5 and 43200 seconds

Assume Role With ExternalId Should Fail As UnsupportedOperation
    Assume Role Should Fail       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  expected_error=UnsupportedOperation  expected_http_code=501  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}  extra_cli_args=--external-id test-external-id

Assume Role With Session Tags Should Fail As UnsupportedOperation
    Assume Role Should Fail       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  expected_error=UnsupportedOperation  expected_http_code=501  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}  extra_cli_args=--tags Key=tag-key1,Value=tag-value1

Assume Role With ExternalId In Query Should Fail As UnsupportedOperation
    Assume Role Should Fail Using Curl Get  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  expected_error=UnsupportedOperation  expected_http_code=501  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}  extra_curl_params=--data-urlencode "ExternalId=test-external-id"

Assume Role With Session Tags In Query Should Fail As UnsupportedOperation
    Assume Role Should Fail Using Curl Get  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  expected_error=UnsupportedOperation  expected_http_code=501  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}  extra_curl_params=--data-urlencode "Tags.member.1.Key=tag-key1" --data-urlencode "Tags.member.1.Value=tag-value1"

Assume Role With Transitive Tag Keys Should Fail As UnsupportedOperation
    Assume Role Should Fail       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  expected_error=UnsupportedOperation  expected_http_code=501  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}  extra_cli_args=--transitive-tag-keys tag-key1

Assume Role With PolicyArns Should Fail As UnsupportedOperation
    Assume Role Should Fail Using Curl  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  expected_error=UnsupportedOperation  expected_http_code=501  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}  extra_curl_params=--data-urlencode "PolicyArns.member.1=arn:aws:iam::123456789012:policy/test-policy"

Assume Role Response Should Include STS Request Headers
    Assume Role Response Headers Should Be Present              ${PERMANENT_ACCESS_KEY_ID}  ${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}

STS session policy ListAllMyBuckets must require volume READ and LIST
    # Positive control
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListAllMyBuckets","Resource":"*"}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} list-buckets --profile sts
    Should Contain                ${output}                     ${ICEBERG_BUCKET_OBS}

    # Negative A: missing LIST
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_LIST_ALL_BUCKETS_VOL_READ_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} list-buckets --profile sts
    Should Contain                ${output}                     AccessDenied

    # Negative B: missing READ
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_LIST_ALL_BUCKETS_VOL_LIST_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} list-buckets --profile sts
    Should Contain                ${output}                     AccessDenied

STS session policy ListBucket must require bucket READ and LIST
    # Positive control
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    List Object Keys Should Succeed  ${ICEBERG_BUCKET_OBS}

    # Negative A: missing LIST
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_READ_UPLOAD_PREFIX_ROLE_ARN}
    List Object Keys Should Fail  ${ICEBERG_BUCKET_OBS}  list-objects  AccessDenied  upload

    # Negative B: missing READ
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_LIST_ROLE_ARN}
    List Object Keys Should Fail  ${ICEBERG_BUCKET_OBS}  list-objects  AccessDenied

STS session policy ListBucketMultipartUploads must require bucket READ and LIST
    # Positive control
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucketMultipartUploads","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} list-multipart-uploads --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Not Contain            ${output}                     AccessDenied

    # Negative A: missing LIST
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${READ_ONLY_ROLE_OBS_ARN} 
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} list-multipart-uploads --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     AccessDenied

    # Negative B: missing READ
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_LIST_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} list-multipart-uploads --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     AccessDenied

STS session policy ListBucketVersions must require bucket READ and LIST
    # Positive control
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucketVersions","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} list-object-versions --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Not Contain            ${output}                     AccessDenied

    # A ListBucket grant must not authorize ListObjectVersions
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} list-object-versions --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     AccessDenied

    # A ListBucketVersions grant must not authorize ListObjects nor ListObjectsV2
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucketVersions","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} list-objects --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     AccessDenied
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} list-objects-v2 --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     AccessDenied

    # Negative A: missing LIST (prefix upload so key READ is satisfied and only bucket LIST is denied)
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_READ_UPLOAD_PREFIX_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} list-object-versions --bucket ${ICEBERG_BUCKET_OBS} --prefix upload --profile sts
    Should Contain                ${output}                     AccessDenied

    # Negative B: missing READ
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_LIST_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} list-object-versions --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     AccessDenied

STS session policy GetBucketAcl must require bucket READ and READ_ACL
    # Positive control
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetBucketAcl","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-bucket-acl --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     Owner

    # Negative A: missing READ_ACL
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_READ_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-bucket-acl --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     AccessDenied

    # Negative B: missing READ
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_READ_ACL_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-bucket-acl --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     AccessDenied

STS session policy PutObject must require key CREATE and WRITE
    # Positive control
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/*"}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    Put Object Should Succeed     ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}

    # Negative A: missing WRITE
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_PUT_OBJECT_KEY_CREATE_ROLE_ARN}
    Put Object Should Fail        ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied

    # Negative B: missing CREATE
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_PUT_OBJECT_KEY_WRITE_ROLE_ARN}
    Put Object Should Fail        ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied

Ranger action-matches PutObject with READ only must deny PutObject
    ${key_suffix} =               Generate Random String        8   [LOWER]
    ${key} =                      Set Variable                  sts-object-${key_suffix}.txt
    ${local_path} =               Set Variable                  ${TEMP_DIR}/${key}
    Create File                   ${local_path}                 action-matches read-only content
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}

    # Role alone: READ permission scoped to PutObject must not allow PutObject.
    Assume Role And Configure STS Profile                       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ACTION_MATCHES_PUTOBJECT_READ_ROLE_ARN}
    Put Object Should Fail        ${ICEBERG_BUCKET_OBS}  ${key}  AccessDenied  ${local_path}

    # Role plus session policy PutObject: still must not allow PutObject.
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ACTION_MATCHES_PUTOBJECT_READ_ROLE_ARN}
    Put Object Should Fail        ${ICEBERG_BUCKET_OBS}  ${key}  AccessDenied  ${local_path}

Ranger action-matches PutObject with CREATE and WRITE allows only PutObject
    ${key_suffix} =               Generate Random String        8   [LOWER]
    ${key} =                      Set Variable                  sts-object-${key_suffix}.txt
    ${local_path} =               Set Variable                  ${TEMP_DIR}/${key}
    Create File                   ${local_path}                 action-matches create-write content

    Assume Role And Configure STS Profile                       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ACTION_MATCHES_PUTOBJECT_CREATE_WRITE_ROLE_ARN}
    Put Object Should Succeed     ${ICEBERG_BUCKET_OBS}  ${key}  ${local_path}
    Get Object Should Fail        ${ICEBERG_BUCKET_OBS}  ${key}  AccessDenied
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} put-object-tagging --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --tagging '{"TagSet":[{"Key":"tag-key1","Value":"tag-value1"}]}' --profile sts
    Should Contain                ${output}                     AccessDenied

Ranger action-matches GetObject with READ allows UploadPartCopy source read
    ${src_key} =                  Set Variable                  ${ICEBERG_BUCKET_TESTFILE}
    ${key_suffix} =               Generate Random String        8   [LOWER]
    ${dest_key} =                 Set Variable                  sts-mpu-action-matches-get-${key_suffix}.txt

    # Positive: GetObject on source + PutObject on destination via action-matches-getobject-putobject Ranger policies and session policy should allow UploadPartCopy.
    ${allow_policy} =             Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${src_key}"},{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${dest_key}"}]}
    Assume Role And Configure STS Profile                       policy_json=${allow_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ACTION_MATCHES_GETOBJECT_PUTOBJECT_ROLE_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} create-multipart-upload --bucket ${ICEBERG_BUCKET_OBS} --key ${dest_key} --profile sts
    ${upload_id} =                Execute                       echo '${output}' | jq -r '.UploadId'
    Should Not Be Empty           ${upload_id}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} upload-part-copy --bucket ${ICEBERG_BUCKET_OBS} --key ${dest_key} --part-number 1 --upload-id ${upload_id} --copy-source ${ICEBERG_BUCKET_OBS}/${src_key} --profile sts
    Should Contain                ${output}                     CopyPartResult

Ranger action-matches Get* with READ allows GetObject but denies PutObject
    ${key_suffix} =               Generate Random String        8   [LOWER]
    ${key} =                      Set Variable                  sts-object-${key_suffix}.txt
    ${local_path} =               Set Variable                  ${TEMP_DIR}/${key}
    Create File                   ${local_path}                 action-matches get-star content

    Assume Role And Configure STS Profile                       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ACTION_MATCHES_GET_STAR_READ_ROLE_ARN}
    Get Object Should Succeed     ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}
    Put Object Should Fail        ${ICEBERG_BUCKET_OBS}  ${key}  AccessDenied  ${local_path}

STS session policy CreateBucket must require bucket CREATE
    ${bucket_suffix} =            Generate Random String        8   [LOWER]
    ${bucket} =                   Set Variable                  sts-bucket-${bucket_suffix}
    ${create_policy} =            Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:CreateBucket","Resource":"arn:aws:s3:::${bucket}"}]}
    ${delete_policy} =            Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:DeleteBucket","Resource":"arn:aws:s3:::${bucket}"}]}

    # Negative: missing CREATE
    Assume Role And Configure STS Profile                       policy_json=${create_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${READ_ONLY_ROLE_OBS_ARN} 
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} create-bucket --bucket ${bucket} --profile sts
    Should Contain                ${output}                     AccessDenied

    # Positive control
    Assume Role And Configure STS Profile                       policy_json=${create_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${STS_TEMP_BUCKET_ROLE_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} create-bucket --bucket ${bucket} --profile sts
    Should Contain                ${output}                     Location
    Should Contain                ${output}                     ${bucket}

    # Cleanup
    Assume Role And Configure STS Profile                       policy_json=${delete_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${STS_TEMP_BUCKET_ROLE_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-bucket --bucket ${bucket} --profile sts
    Should Not Contain            ${output}                     AccessDenied

STS session policy DeleteBucket must require bucket DELETE
    ${delete_policy} =            Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:DeleteBucket","Resource":"arn:aws:s3:::${STS_BUCKET_TO_DELETE}"}]}

    # Bucket was created as a different principal so bucket-owner privileges
    # do not mask missing DELETE permissions in the negative case.
    Kinit test user               ${ICEBERG_SVC_CATALOG_USER}   svc-iceberg-rest-catalog.keytab

    # Negative: missing DELETE
    Assume Role And Configure STS Profile                       policy_json=${delete_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${READ_ONLY_ROLE_OBS_ARN} 
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-bucket --bucket ${STS_BUCKET_TO_DELETE} --profile sts
    Should Contain                ${output}                     AccessDenied

    # Positive control
    Assume Role And Configure STS Profile                       policy_json=${delete_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${STS_TEMP_BUCKET_ROLE_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-bucket --bucket ${STS_BUCKET_TO_DELETE} --profile sts
    Should Not Contain            ${output}                     AccessDenied

STS session policy PutBucketAcl must require bucket WRITE_ACL
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutBucketAcl","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}

    # Positive control
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} put-bucket-acl --bucket ${ICEBERG_BUCKET_OBS} --grant-read "" --profile sts
    Should Not Contain            ${output}                     AccessDenied

    # Negative: missing WRITE_ACL
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_READ_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} put-bucket-acl --bucket ${ICEBERG_BUCKET_OBS} --grant-read "" --profile sts
    Should Contain                ${output}                     AccessDenied

STS session policy GetBucketTagging must require bucket READ
    ${put_tag_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutBucketTagging","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}
    ${get_tag_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetBucketTagging","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}
    ${delete_tag_policy} =        Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutBucketTagging","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}

    Assume Role And Configure STS Profile                       policy_json=${put_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} put-bucket-tagging --bucket ${ICEBERG_BUCKET_OBS} --tagging '${STS_BUCKET_TAGGING_JSON}' --profile sts
    Should Not Contain            ${output}                     AccessDenied

    # Positive control
    Assume Role And Configure STS Profile                       policy_json=${get_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-bucket-tagging --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     sts-tag

    # Negative: missing READ
    Assume Role And Configure STS Profile                       policy_json=${get_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_LIST_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-bucket-tagging --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     AccessDenied

    Assume Role And Configure STS Profile                       policy_json=${delete_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-bucket-tagging --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Not Contain            ${output}                     AccessDenied

STS session policy PutBucketTagging must require bucket READ and WRITE
    ${put_tag_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutBucketTagging","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}
    ${delete_tag_policy} =        Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutBucketTagging","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}

    # Positive control
    Assume Role And Configure STS Profile                       policy_json=${put_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} put-bucket-tagging --bucket ${ICEBERG_BUCKET_OBS} --tagging '${STS_BUCKET_TAGGING_JSON}' --profile sts
    Should Not Contain            ${output}                     AccessDenied

    # Negative A: missing WRITE
    Assume Role And Configure STS Profile                       policy_json=${put_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_READ_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} put-bucket-tagging --bucket ${ICEBERG_BUCKET_OBS} --tagging '${STS_BUCKET_TAGGING_JSON}' --profile sts
    Should Contain                ${output}                     AccessDenied

    # Negative B: missing READ
    Assume Role And Configure STS Profile                       policy_json=${put_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_WRITE_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} put-bucket-tagging --bucket ${ICEBERG_BUCKET_OBS} --tagging '${STS_BUCKET_TAGGING_JSON}' --profile sts
    Should Contain                ${output}                     AccessDenied

    Assume Role And Configure STS Profile                       policy_json=${delete_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-bucket-tagging --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Not Contain            ${output}                     AccessDenied

STS session policy PutBucketTagging must authorize DeleteBucketTagging with bucket READ and WRITE
    ${put_tag_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutBucketTagging","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}
    ${delete_tag_policy} =        Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutBucketTagging","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}
    ${get_tag_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetBucketTagging","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}

    Assume Role And Configure STS Profile                       policy_json=${put_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} put-bucket-tagging --bucket ${ICEBERG_BUCKET_OBS} --tagging '${STS_BUCKET_TAGGING_JSON}' --profile sts
    Should Not Contain            ${output}                     AccessDenied

    # Negative A: missing WRITE
    Assume Role And Configure STS Profile                       policy_json=${delete_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_READ_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-bucket-tagging --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     AccessDenied

    # Negative B: missing READ
    Assume Role And Configure STS Profile                       policy_json=${delete_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_WRITE_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-bucket-tagging --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     AccessDenied

    # Positive control
    Assume Role And Configure STS Profile                       policy_json=${delete_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-bucket-tagging --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Not Contain            ${output}                     AccessDenied

    Assume Role And Configure STS Profile                       policy_json=${get_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-bucket-tagging --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     NoSuchTagSet

STS session policy GetLifecycleConfiguration must require bucket READ
    ${put_lifecycle_policy} =     Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutLifecycleConfiguration","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}
    ${get_lifecycle_policy} =     Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetLifecycleConfiguration","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}
    ${delete_lifecycle_policy} =  Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutLifecycleConfiguration","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}

    Assume Role And Configure STS Profile                       policy_json=${put_lifecycle_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} put-bucket-lifecycle-configuration --bucket ${ICEBERG_BUCKET_OBS} --lifecycle-configuration '${STS_LIFECYCLE_JSON}' --profile sts
    Should Not Contain            ${output}                     AccessDenied

    # Positive control
    Assume Role And Configure STS Profile                       policy_json=${get_lifecycle_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-bucket-lifecycle-configuration --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     sts-lifecycle-rule

    # Negative: missing READ
    Assume Role And Configure STS Profile                       policy_json=${get_lifecycle_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_LIST_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-bucket-lifecycle-configuration --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     AccessDenied

    Assume Role And Configure STS Profile                       policy_json=${delete_lifecycle_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-bucket-lifecycle --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Not Contain            ${output}                     AccessDenied

STS session policy PutLifecycleConfiguration must require bucket READ and WRITE
    ${put_lifecycle_policy} =     Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutLifecycleConfiguration","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}
    ${delete_lifecycle_policy} =  Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutLifecycleConfiguration","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}

    # Positive control
    Assume Role And Configure STS Profile                       policy_json=${put_lifecycle_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} put-bucket-lifecycle-configuration --bucket ${ICEBERG_BUCKET_OBS} --lifecycle-configuration '${STS_LIFECYCLE_JSON}' --profile sts
    Should Not Contain            ${output}                     AccessDenied

    # Negative A: missing WRITE
    Assume Role And Configure STS Profile                       policy_json=${put_lifecycle_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_READ_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} put-bucket-lifecycle-configuration --bucket ${ICEBERG_BUCKET_OBS} --lifecycle-configuration '${STS_LIFECYCLE_JSON}' --profile sts
    Should Contain                ${output}                     AccessDenied

    # Negative B: missing READ
    Assume Role And Configure STS Profile                       policy_json=${put_lifecycle_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_WRITE_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} put-bucket-lifecycle-configuration --bucket ${ICEBERG_BUCKET_OBS} --lifecycle-configuration '${STS_LIFECYCLE_JSON}' --profile sts
    Should Contain                ${output}                     AccessDenied

    Assume Role And Configure STS Profile                       policy_json=${delete_lifecycle_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-bucket-lifecycle --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Not Contain            ${output}                     AccessDenied

STS session policy PutLifecycleConfiguration must authorize DeleteBucketLifecycle with bucket READ and WRITE
    ${put_lifecycle_policy} =     Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutLifecycleConfiguration","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}
    ${delete_lifecycle_policy} =  Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutLifecycleConfiguration","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}
    ${get_lifecycle_policy} =     Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetLifecycleConfiguration","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}

    Assume Role And Configure STS Profile                       policy_json=${put_lifecycle_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} put-bucket-lifecycle-configuration --bucket ${ICEBERG_BUCKET_OBS} --lifecycle-configuration '${STS_LIFECYCLE_JSON}' --profile sts
    Should Not Contain            ${output}                     AccessDenied

    # Negative A: missing WRITE
    Assume Role And Configure STS Profile                       policy_json=${delete_lifecycle_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_READ_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-bucket-lifecycle --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     AccessDenied

    # Negative B: missing READ
    Assume Role And Configure STS Profile                       policy_json=${delete_lifecycle_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_WRITE_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-bucket-lifecycle --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     AccessDenied

    # Positive control
    Assume Role And Configure STS Profile                       policy_json=${delete_lifecycle_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-bucket-lifecycle --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Not Contain            ${output}                     AccessDenied

    Assume Role And Configure STS Profile                       policy_json=${get_lifecycle_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-bucket-lifecycle-configuration --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain                ${output}                     NoSuchLifecycleConfiguration

STS session policy GetObjectTagging must require key READ
    ${key_suffix} =               Generate Random String        8   [LOWER]
    ${key} =                      Set Variable                  sts-object-${key_suffix}.txt
    ${local_path} =               Set Variable                  ${TEMP_DIR}/${key}
    Create File                   ${local_path}                 get-object-tagging content
    ${put_policy} =               Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}
    ${get_tag_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObjectTagging","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}

    Assume Role And Configure STS Profile                       policy_json=${put_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    Put Object Should Succeed     ${ICEBERG_BUCKET_OBS}  ${key}  ${local_path}

    # Positive control
    Assume Role And Configure STS Profile                       policy_json=${get_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-object-tagging --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --profile sts
    Should Contain                ${output}                     TagSet
    ${tag_count} =                Execute                       echo '${output}' | jq -r '.TagSet | length'
    Should Be Equal As Strings    ${tag_count}                  0

    # Negative: missing READ - ${PARTIAL_BUCKET_READ_ROLE_ARN} has LIST permission on the key
    Assume Role And Get Temporary Credentials                   policy_json=${get_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_READ_ROLE_ARN}
    Configure STS Profile         ${STS_ACCESS_KEY_ID}  ${STS_SECRET_KEY}  ${STS_SESSION_TOKEN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-object-tagging --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --profile sts
    Should Contain                ${output}                     AccessDenied

STS session policy PutObjectTagging must require key WRITE
    ${key_suffix} =               Generate Random String        8   [LOWER]
    ${key} =                      Set Variable                  sts-object-${key_suffix}.txt
    ${local_path} =               Set Variable                  ${TEMP_DIR}/${key}
    Create File                   ${local_path}                 put-object-tagging content
    ${put_policy} =               Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}
    ${get_tag_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObjectTagging","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}
    ${put_tag_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObjectTagging","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}

    Assume Role And Configure STS Profile                       policy_json=${put_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    Put Object Should Succeed     ${ICEBERG_BUCKET_OBS}  ${key}  ${local_path}

    # Positive control
    Assume Role And Configure STS Profile                       policy_json=${put_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} put-object-tagging --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --tagging '{"TagSet":[{"Key":"tag-key1","Value":"tag-value1"}]}' --profile sts
    Should Not Contain            ${output}                     AccessDenied

    # Read tags with a session that allows GetObjectTagging
    Assume Role And Configure STS Profile                       policy_json=${get_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-object-tagging --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --profile sts
    Should Contain                ${output}                     TagSet
    ${tag_count} =                Execute                       echo '${output}' | jq -r '.TagSet | length'
    Should Be Equal As Strings    ${tag_count}                  1

    # Negative: missing WRITE
    Assume Role And Get Temporary Credentials                   policy_json=${put_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_READ_ROLE_ARN}
    Configure STS Profile         ${STS_ACCESS_KEY_ID}  ${STS_SECRET_KEY}  ${STS_SESSION_TOKEN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} put-object-tagging --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --tagging '{"TagSet":[{"Key":"tag-key2","Value":"tag-value2"}]}' --profile sts
    Should Contain                ${output}                     AccessDenied

STS session policy DeleteObjectTagging must require key WRITE
    ${key_suffix} =               Generate Random String        8   [LOWER]
    ${key} =                      Set Variable                  sts-object-${key_suffix}.txt
    ${local_path} =               Set Variable                  ${TEMP_DIR}/${key}
    Create File                   ${local_path}                 delete-object-tagging content
    ${put_policy} =               Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}
    ${put_tag_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObjectTagging","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}
    ${delete_tag_policy} =        Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:DeleteObjectTagging","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}

    Assume Role And Configure STS Profile                       policy_json=${put_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    Put Object Should Succeed     ${ICEBERG_BUCKET_OBS}  ${key}  ${local_path}

    # Seed a tag so the delete actually has something to remove.
    Assume Role And Configure STS Profile                       policy_json=${put_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} put-object-tagging --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --tagging '{"TagSet":[{"Key":"tag-key1","Value":"tag-value1"}]}' --profile sts
    Should Not Contain            ${output}                     AccessDenied

    # Negative: missing WRITE
    Assume Role And Configure STS Profile                       policy_json=${delete_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_READ_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-object-tagging --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --profile sts
    Should Contain                ${output}                     AccessDenied

    # Positive control
    Assume Role And Configure STS Profile                       policy_json=${delete_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-object-tagging --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --profile sts
    Should Not Contain            ${output}                     AccessDenied

    # Read tags with a session that allows GetObjectTagging
    ${get_tag_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObjectTagging","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}
    Assume Role And Get Temporary Credentials                   policy_json=${get_tag_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    Configure STS Profile         ${STS_ACCESS_KEY_ID}  ${STS_SECRET_KEY}  ${STS_SESSION_TOKEN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-object-tagging --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --profile sts
    Should Contain                ${output}                     TagSet
    ${tag_count} =                Execute                       echo '${output}' | jq -r '.TagSet | length'
    Should Be Equal As Strings    ${tag_count}                  0

STS session policy DeleteObject must require key DELETE
    ${key_suffix} =               Generate Random String        8   [LOWER]
    ${key} =                      Set Variable                  sts-object-${key_suffix}.txt
    ${local_path} =               Set Variable                  ${TEMP_DIR}/${key}
    Create File                   ${local_path}                 delete-object content
    ${put_policy} =               Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}
    ${delete_object_policy} =     Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}

    Assume Role And Configure STS Profile                       policy_json=${put_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    Put Object Should Succeed     ${ICEBERG_BUCKET_OBS}  ${key}  ${local_path}

    # Negative: missing DELETE
    Assume Role And Configure STS Profile                       policy_json=${delete_object_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_READ_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-object --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --profile sts
    Should Contain                ${output}                     AccessDenied

    # Positive control
    Assume Role And Configure STS Profile                       policy_json=${delete_object_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-object --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --profile sts
    Should Not Contain            ${output}                     AccessDenied

STS session policy RenameObject must require DeleteObject on source and PutObject on destination
    ${key_suffix} =               Generate Random String        8   [LOWER]
    ${source} =                   Set Variable                  sts-rename-source-${key_suffix}.txt
    ${destination} =              Set Variable                  sts-rename-destination-${key_suffix}.txt
    ${local_path} =               Set Variable                  ${TEMP_DIR}/${source}
    Create File                   ${local_path}                 rename-object content
    # aws is AWS CLI v1 in the test image, which does not have rename-object
    ${rename} =                   Set Variable                  aws2 s3api --endpoint-url ${S3G_ENDPOINT_URL} rename-object --bucket ${ICEBERG_BUCKET_FSO} --key ${destination} --rename-source ${source} --profile sts
    ${put_source_policy} =        Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_FSO}/${source}"},{"Effect":"Allow","Action":["s3:DeleteObject","s3:PutObject"],"Resource":"arn:aws:s3:::${ICEBERG_BUCKET_FSO}/${destination}"}]}
    ${delete_destination_policy} =  Set Variable                {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:DeleteObject","s3:PutObject"],"Resource":"arn:aws:s3:::${ICEBERG_BUCKET_FSO}/${source}"},{"Effect":"Allow","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_FSO}/${destination}"}]}
    ${rename_policy} =            Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_FSO}/${source}"},{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_FSO}/${destination}"}]}

    Assume Role And Configure STS Profile                       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
    Put Object Should Succeed     ${ICEBERG_BUCKET_FSO}  ${source}  ${local_path}

    # Negative A: PutObject is not enough on the source
    Assume Role And Configure STS Profile                       policy_json=${put_source_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
    ${output} =                   Execute And Ignore Error      ${rename}
    Should Contain                ${output}                     AccessDenied

    # Negative B: DeleteObject is not enough on the destination
    Assume Role And Configure STS Profile                       policy_json=${delete_destination_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
    ${output} =                   Execute And Ignore Error      ${rename}
    Should Contain                ${output}                     AccessDenied

    # Positive control: only the action that each key is checked for
    Assume Role And Configure STS Profile                       policy_json=${rename_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
    Execute                       ${rename}

    # Verify and clean up using a full-permission token.
    Assume Role And Configure STS Profile                       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
    Get Object Should Fail        ${ICEBERG_BUCKET_FSO}  ${source}  NoSuchKey
    Get Object Should Succeed     ${ICEBERG_BUCKET_FSO}  ${destination}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-object --bucket ${ICEBERG_BUCKET_FSO} --key ${destination} --profile sts
    Should Not Contain            ${output}                     AccessDenied

STS session policy ListMultipartUploadParts must require key READ
    ${key_suffix} =               Generate Random String        8   [LOWER]
    ${key} =                      Set Variable                  sts-mpu-${key_suffix}.txt
    ${local_path} =               Set Variable                  ${TEMP_DIR}/${key}
    Create File                   ${local_path}                 list multipart upload content
    ${put_policy} =               Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}
    ${list_parts_policy} =        Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListMultipartUploadParts","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}

    Assume Role And Configure STS Profile                       policy_json=${put_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} create-multipart-upload --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --profile sts
    ${upload_id} =                Execute                       echo '${output}' | jq -r '.UploadId'
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} upload-part --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --part-number 1 --body ${local_path} --upload-id ${upload_id} --profile sts
    Should Contain                ${output}                     ETag

    # Positive control
    Assume Role And Configure STS Profile                       policy_json=${list_parts_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} list-parts --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --upload-id ${upload_id} --profile sts
    Should Contain                ${output}                     PartNumber

    # Negative: missing READ
    Assume Role And Configure STS Profile                       policy_json=${list_parts_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_LIST_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} list-parts --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --upload-id ${upload_id} --profile sts
    Should Contain                ${output}                     AccessDenied

STS session policy AbortMultipartUpload must require key WRITE
    ${key_suffix} =               Generate Random String        8   [LOWER]
    ${key} =                      Set Variable                  sts-mpu-${key_suffix}.txt
    ${local_path} =               Set Variable                  ${TEMP_DIR}/${key}
    Create File                   ${local_path}                 abort multipart upload content
    ${put_policy} =               Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}
    ${abort_policy} =             Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:AbortMultipartUpload","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}

    Assume Role And Configure STS Profile                       policy_json=${put_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} create-multipart-upload --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --profile sts
    ${upload_id} =                Execute                       echo '${output}' | jq -r '.UploadId'
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} upload-part --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --part-number 1 --body ${local_path} --upload-id ${upload_id} --profile sts
    Should Contain                ${output}                     ETag

    # Negative: missing WRITE
    Assume Role And Configure STS Profile                       policy_json=${abort_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_READ_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} abort-multipart-upload --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --upload-id ${upload_id} --profile sts
    Should Contain                ${output}                     AccessDenied

    # Positive control
    Assume Role And Configure STS Profile                       policy_json=${abort_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} abort-multipart-upload --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --upload-id ${upload_id} --profile sts
    Should Not Contain            ${output}                     AccessDenied

STS session policy GetObjectAttributes must require GetObject and GetObjectAttributes with key READ
    ${key_suffix} =               Generate Random String        8   [LOWER]
    ${key} =                      Set Variable                  sts-object-${key_suffix}.txt
    ${local_path} =               Set Variable                  ${TEMP_DIR}/${key}
    Create File                   ${local_path}                 get-object-attributes content
    ${put_policy} =               Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}
    ${get_attrs_policy} =         Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject","s3:GetObjectAttributes"],"Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}
    ${get_object_only_policy} =   Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}
    ${get_attrs_only_policy} =    Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObjectAttributes","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}

    Assume Role And Configure STS Profile                       policy_json=${put_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    Put Object Should Succeed     ${ICEBERG_BUCKET_OBS}  ${key}  ${local_path}

    # Positive control
    Assume Role And Configure STS Profile                       policy_json=${get_attrs_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-object-attributes --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --object-attributes ETag --profile sts
    Should Contain                ${output}                     ETag

    # Negative A: session policy with only GetObjectAttributes
    Assume Role And Configure STS Profile                       policy_json=${get_attrs_only_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-object-attributes --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --object-attributes ETag --profile sts
    Should Contain                ${output}                     AccessDenied

    # Negative B: session policy with only GetObject
    Assume Role And Configure STS Profile                       policy_json=${get_object_only_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-object-attributes --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --object-attributes ETag --profile sts
    Should Contain                ${output}                     AccessDenied

    # Negative C: missing key READ
    Assume Role And Configure STS Profile                       policy_json=${get_attrs_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${PARTIAL_BUCKET_READ_ROLE_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-object-attributes --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --object-attributes ETag --profile sts
    Should Contain                ${output}                     AccessDenied

STS session policy containing only GetObject must deny GetObjectTagging
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${ICEBERG_BUCKET_TESTFILE}"}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    Get Object Should Succeed     ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-object-tagging --bucket ${ICEBERG_BUCKET_OBS} --key ${ICEBERG_BUCKET_TESTFILE} --profile sts
    Should Contain                ${output}                     AccessDenied

STS session policy containing only PutObject must deny PutObjectTagging and DeleteObjectTagging
    ${key_suffix} =               Generate Random String        8   [LOWER]
    ${key} =                      Set Variable                  sts-object-${key_suffix}.txt
    ${local_path} =               Set Variable                  ${TEMP_DIR}/${key}
    Create File                   ${local_path}                 put-object-only policy content
    ${put_only_policy} =          Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${key}"}]}

    Assume Role And Configure STS Profile                       policy_json=${put_only_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    Put Object Should Succeed     ${ICEBERG_BUCKET_OBS}  ${key}  ${local_path}

    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} put-object-tagging --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --tagging '{"TagSet":[{"Key":"tag-key1","Value":"tag-value1"}]}' --profile sts
    Should Contain                ${output}                     AccessDenied
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-object-tagging --bucket ${ICEBERG_BUCKET_OBS} --key ${key} --profile sts
    Should Contain                ${output}                     AccessDenied

STS session policy CopyObject must require source GetObject and destination PutObject
    ${src_key} =                  Set Variable                  ${ICEBERG_BUCKET_TESTFILE}
    ${key_suffix} =               Generate Random String        8   [LOWER]
    ${dest_key} =                 Set Variable                  sts-copy-dest-${key_suffix}.txt

    # Positive: GetObject on source + PutObject on destination should allow CopyObject
    ${copy_allow_policy} =        Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${src_key}"},{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${dest_key}"}]}
    Assume Role And Configure STS Profile                       policy_json=${copy_allow_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} copy-object --bucket ${ICEBERG_BUCKET_OBS} --key ${dest_key} --copy-source ${ICEBERG_BUCKET_OBS}/${src_key} --profile sts
    Should Contain                ${output}                     CopyObjectResult

    # Negative A: missing source GetObject should deny CopyObject even with destination PutObject
    ${copy_missing_source_get} =  Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${dest_key}"}]}
    Assume Role And Configure STS Profile                       policy_json=${copy_missing_source_get}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} copy-object --bucket ${ICEBERG_BUCKET_OBS} --key ${dest_key} --copy-source ${ICEBERG_BUCKET_OBS}/${src_key} --profile sts
    Should Contain                ${output}                     AccessDenied

    # Negative B: missing destination PutObject should deny CopyObject even with source GetObject
    ${copy_missing_dest_put} =    Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${src_key}"}]}
    Assume Role And Configure STS Profile                       policy_json=${copy_missing_dest_put}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} copy-object --bucket ${ICEBERG_BUCKET_OBS} --key ${dest_key} --copy-source ${ICEBERG_BUCKET_OBS}/${src_key} --profile sts
    Should Contain                ${output}                     AccessDenied

STS session policy UploadPartCopy must require source GetObject and destination PutObject
    ${src_key} =                  Set Variable                  ${ICEBERG_BUCKET_TESTFILE}
    ${key_suffix} =               Generate Random String        8   [LOWER]
    ${dest_key} =                 Set Variable                  sts-mpu-copy-${key_suffix}.txt

    # Positive: GetObject on source + PutObject on destination should allow UploadPartCopy
    ${allow_policy} =             Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${src_key}"},{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${dest_key}"}]}
    Assume Role And Configure STS Profile                       policy_json=${allow_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} create-multipart-upload --bucket ${ICEBERG_BUCKET_OBS} --key ${dest_key} --profile sts
    ${upload_id} =                Execute                       echo '${output}' | jq -r '.UploadId'
    Should Not Be Empty           ${upload_id}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} upload-part-copy --bucket ${ICEBERG_BUCKET_OBS} --key ${dest_key} --part-number 1 --upload-id ${upload_id} --copy-source ${ICEBERG_BUCKET_OBS}/${src_key} --profile sts
    Should Contain                ${output}                     CopyPartResult

    # Negative A: missing source GetObject should deny UploadPartCopy even with destination PutObject
    ${missing_source_get} =       Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${dest_key}"}]}
    Assume Role And Configure STS Profile                       policy_json=${missing_source_get}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} create-multipart-upload --bucket ${ICEBERG_BUCKET_OBS} --key ${dest_key} --profile sts
    ${upload_id} =                Execute                       echo '${output}' | jq -r '.UploadId'
    Should Not Be Empty           ${upload_id}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} upload-part-copy --bucket ${ICEBERG_BUCKET_OBS} --key ${dest_key} --part-number 1 --upload-id ${upload_id} --copy-source ${ICEBERG_BUCKET_OBS}/${src_key} --profile sts
    Should Contain                ${output}                     AccessDenied

    # Negative B: missing destination PutObject should deny UploadPartCopy even with source GetObject
    # Create MPU under PutObject so we can get an upload ID first.
    ${put_only_policy} =          Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${dest_key}"}]}
    Assume Role And Configure STS Profile                       policy_json=${put_only_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} create-multipart-upload --bucket ${ICEBERG_BUCKET_OBS} --key ${dest_key} --profile sts
    ${upload_id} =                Execute                       echo '${output}' | jq -r '.UploadId'
    Should Not Be Empty           ${upload_id}
    # Switch to GetObject-only policy for the actual UploadPartCopy call.
    ${missing_dest_put} =         Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${src_key}"}]}
    Assume Role And Configure STS Profile                       policy_json=${missing_dest_put}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${output} =                   Execute And Ignore Error      aws s3api --endpoint-url ${S3G_ENDPOINT_URL} upload-part-copy --bucket ${ICEBERG_BUCKET_OBS} --key ${dest_key} --part-number 1 --upload-id ${upload_id} --copy-source ${ICEBERG_BUCKET_OBS}/${src_key} --profile sts
    Should Contain                ${output}                     AccessDenied

Ranger action-matches UploadPartCopy expected-owner should allow
    ${src_bucket} =              Set Variable                  ${ICEBERG_BUCKET_OBS}
    ${dest_bucket} =             Set Variable                  ${ICEBERG_BUCKET_OBS}
    ${src_key} =                 Set Variable                  ${ICEBERG_BUCKET_TESTFILE}
    ${key_suffix} =              Generate Random String        8   [LOWER]
    ${dest_key} =                Set Variable                  sts-mpu-expected-owner-${key_suffix}.txt

    # Discover source/destination bucket owners (needed to avoid BucketOwnerMismatch).
    ${acl_policy} =              Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetBucketAcl","Resource":"arn:aws:s3:::${dest_bucket}"}]}
    Assume Role And Configure STS Profile                       policy_json=${acl_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${src_acl} =                 Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-bucket-acl --bucket ${src_bucket} --output json --profile sts
    ${dst_acl} =                 Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-bucket-acl --bucket ${dest_bucket} --output json --profile sts
    ${src_owner} =               Execute                       echo '${src_acl}' | jq -r '.Owner.DisplayName // .Owner.ID'
    ${dst_owner} =               Execute                       echo '${dst_acl}' | jq -r '.Owner.DisplayName // .Owner.ID'

    ${allow_policy} =            Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::${src_bucket}/${src_key}"},{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${dest_bucket}/${dest_key}"}]}
    Assume Role And Configure STS Profile                       policy_json=${allow_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ACTION_MATCHES_UPLOADPARTCOPY_EXPECTED_OWNER_ROLE_ARN}

    ${output} =                  Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} create-multipart-upload --bucket ${dest_bucket} --key ${dest_key} --profile sts
    ${upload_id} =               Execute                       echo '${output}' | jq -r '.UploadId'
    Should Not Be Empty          ${upload_id}

    ${output} =                  Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} upload-part-copy --bucket ${dest_bucket} --key ${dest_key} --part-number 1 --upload-id ${upload_id} --copy-source ${src_bucket}/${src_key} --expected-source-bucket-owner ${src_owner} --expected-bucket-owner ${dst_owner} --profile sts
    Should Contain               ${output}                     CopyPartResult

Ranger action-matches CopyObject expected-owner should allow
    ${src_bucket} =              Set Variable                  ${ICEBERG_BUCKET_OBS}
    ${dest_bucket} =             Set Variable                  ${ICEBERG_BUCKET_OBS}
    ${src_key} =                 Set Variable                  ${ICEBERG_BUCKET_TESTFILE}
    ${key_suffix} =              Generate Random String        8   [LOWER]
    ${dest_key} =                Set Variable                  sts-copy-expected-owner-${key_suffix}.txt

    # Discover source/destination bucket owners (needed to avoid BucketOwnerMismatch).
    ${acl_policy} =              Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetBucketAcl","Resource":"arn:aws:s3:::${dest_bucket}"}]}
    Assume Role And Configure STS Profile                       policy_json=${acl_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${src_acl} =                 Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-bucket-acl --bucket ${src_bucket} --output json --profile sts
    ${dst_acl} =                 Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-bucket-acl --bucket ${dest_bucket} --output json --profile sts
    ${src_owner} =               Execute                       echo '${src_acl}' | jq -r '.Owner.DisplayName // .Owner.ID'
    ${dst_owner} =               Execute                       echo '${dst_acl}' | jq -r '.Owner.DisplayName // .Owner.ID'

    ${allow_policy} =            Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::${src_bucket}/${src_key}"},{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::${dest_bucket}/${dest_key}"}]}
    Assume Role And Configure STS Profile                       policy_json=${allow_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ACTION_MATCHES_UPLOADPARTCOPY_EXPECTED_OWNER_ROLE_ARN}

    ${output} =                  Execute                       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} copy-object --bucket ${dest_bucket} --key ${dest_key} --copy-source ${src_bucket}/${src_key} --expected-source-bucket-owner ${src_owner} --expected-bucket-owner ${dst_owner} --profile sts
    Should Contain               ${output}                     CopyObjectResult

STS session policy s3:* on bucket resource must allow bucket APIs but deny ListAllMyBuckets and object APIs
    ${bucket_star_policy} =      Set Variable                   {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}"}]}
    Assume Role And Configure STS Profile                       policy_json=${bucket_star_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}

    # Bucket APIs should work
    List Object Keys Should Succeed  ${ICEBERG_BUCKET_OBS}

    ${output} =                  Execute                        aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-bucket-acl --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain               ${output}                      Owner

    # ListAllMyBuckets should NOT work (needs Resource="*" or Resource="arn:aws:s3:::*")
    ${output} =                  Execute And Ignore Error       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} list-buckets --profile sts
    Should Contain               ${output}                      AccessDenied

    # Object APIs should NOT work
    Get Object Should Fail       ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied

    ${key_suffix} =              Generate Random String         8   [LOWER]
    ${key} =                     Set Variable                   sts-bucket-star-${key_suffix}.txt
    ${local_path} =              Set Variable                   ${TEMP_DIR}/${key}
    Create File                  ${local_path}                  bucket-star policy should deny PutObject
    Put Object Should Fail       ${ICEBERG_BUCKET_OBS}  ${key}  AccessDenied  ${local_path}

STS session policy s3:* on object resource must allow object APIs but deny ListAllMyBuckets and bucket APIs
    ${key_suffix} =              Generate Random String         8   [LOWER]
    ${local_path} =              Set Variable                   ${TEMP_DIR}/object-star-${key_suffix}.txt
    Create File                  ${local_path}                  object-star policy content
    ${object_star_policy} =      Set Variable                   {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::${ICEBERG_BUCKET_OBS}/${ICEBERG_BUCKET_TESTFILE}"}]}
    Assume Role And Configure STS Profile                       policy_json=${object_star_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}

    # Object APIs should work (on that single object ARN)
    Get Object Should Succeed    ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}
    Put Object Should Succeed    ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}  ${local_path}
    Get Object Should Fail       ${ICEBERG_BUCKET_OBS}  file1again.txt  AccessDenied

    # ListAllMyBuckets should NOT work (needs Resource="*" or Resource="arn:aws:s3:::*")
    ${output} =                  Execute And Ignore Error       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} list-buckets --profile sts
    Should Contain               ${output}                      AccessDenied

    # Bucket APIs should NOT work
    List Object Keys Should Fail  ${ICEBERG_BUCKET_OBS}  list-objects  AccessDenied

    ${output} =                  Execute And Ignore Error       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} get-bucket-acl --bucket ${ICEBERG_BUCKET_OBS} --profile sts
    Should Contain               ${output}                      AccessDenied

STS session policy s3:* on * must allow ListAllMyBuckets, Create/ListBucket, and GetObject/PutObject
    ${bucket_suffix} =           Generate Random String         8   [LOWER]
    ${bucket} =                  Set Variable                   sts-bucket-${bucket_suffix}
    ${key_suffix} =              Generate Random String         8   [LOWER]
    ${key} =                     Set Variable                   sts-object-${key_suffix}.txt
    ${local_path} =              Set Variable                   ${TEMP_DIR}/${key}
    ${download_path} =           Set Variable                   ${TEMP_DIR}/${key}.download
    Create File                  ${local_path}                  star-star policy content

    ${star_policy} =             Set Variable                   {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}
    Assume Role And Configure STS Profile                       policy_json=${star_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${STS_TEMP_BUCKET_ROLE_ARN}

    # ListAllMyBuckets should work
    ${output} =                  Execute                        aws s3api --endpoint-url ${S3G_ENDPOINT_URL} list-buckets --profile sts
    Should Contain               ${output}                      ${ICEBERG_BUCKET_OBS}

    # Create/ListBucket should work
    ${output} =                  Execute                        aws s3api --endpoint-url ${S3G_ENDPOINT_URL} create-bucket --bucket ${bucket} --profile sts
    Should Contain               ${output}                      Location

    List Object Keys Should Succeed  ${bucket}

    # Object APIs should work
    Put Object Should Succeed    ${bucket}  ${key}  ${local_path}
    Get Object Should Succeed    ${bucket}  ${key}  ${download_path}

    # Cleanup
    ${output} =                  Execute                        aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-object --bucket ${bucket} --key ${key} --profile sts
    Should Not Contain           ${output}                      AccessDenied
    ${output} =                  Execute                        aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-bucket --bucket ${bucket} --profile sts
    Should Not Contain           ${output}                      AccessDenied

STS session policy containing only GetObject must deny DeleteObjects
    ${bucket_suffix} =           Generate Random String         8   [LOWER]
    ${bucket} =                  Set Variable                   sts-bucket-deleteobjects-${bucket_suffix}
    ${key_suffix} =              Generate Random String         8   [LOWER]
    ${key} =                     Set Variable                   sts-deny-deleteobjects-${key_suffix}.txt
    ${local_path} =              Set Variable                   ${TEMP_DIR}/${key}
    Create File                  ${local_path}                  deleteobjects deny test content

    # Create bucket and object with full STS temp-bucket role permissions.
    Assume Role And Configure STS Profile                       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${STS_TEMP_BUCKET_ROLE_ARN}
    ${output} =                  Execute                        aws s3api --endpoint-url ${S3G_ENDPOINT_URL} create-bucket --bucket ${bucket} --profile sts
    Should Contain               ${output}                      Location
    ${output} =                  Execute                        aws s3api --endpoint-url ${S3G_ENDPOINT_URL} put-object --bucket ${bucket} --key ${key} --body ${local_path} --profile sts
    Should Contain               ${output}                      "ETag"

    # Restrict token to GetObject-only via session policy. DeleteObjects must return AccessDenied.
    ${session_policy} =          Set Variable                   {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::${bucket}/*"}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${STS_TEMP_BUCKET_ROLE_ARN}
    ${output} =                  Execute And Ignore Error       aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-objects --bucket ${bucket} --delete 'Objects=[{Key=${key}}],Quiet=false' --profile sts
    Run Keyword And Continue On Failure  Should Contain         ${output}                      AccessDenied

    # Cleanup using a full-permission token.
    Assume Role And Configure STS Profile                       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${STS_TEMP_BUCKET_ROLE_ARN}
    ${output} =                  Execute                        aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-object --bucket ${bucket} --key ${key} --profile sts
    Should Not Contain           ${output}                      AccessDenied
    ${output} =                  Execute                        aws s3api --endpoint-url ${S3G_ENDPOINT_URL} delete-bucket --bucket ${bucket} --profile sts
    Should Not Contain           ${output}                      AccessDenied

STS Session Policy On Linked Bucket Grants GetObject On Source Bucket
    # Same-volume linked buckets (e.g. s3v/s3v-iceberg -> s3v/iceberg): session policy scoped to the linked
    # bucket must also authorize ListBucket and GetObject on the source bucket.
    Kinit test user               ${ICEBERG_SVC_CATALOG_USER}   ${ICEBERG_SVC_CATALOG_USER}.keytab
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:ListBucket","s3:GetObject"],"Resource":["arn:aws:s3:::${STS_LINK_BUCKET_LINKED}","arn:aws:s3:::${STS_LINK_BUCKET_LINKED}/*"]}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${STS_LINK_BUCKET_ROLE_ARN}
    Head Bucket Should Succeed    ${STS_LINK_BUCKET_LINKED}
    Get Object Should Succeed     ${STS_LINK_BUCKET_LINKED}     ${STS_LINK_BUCKET_TESTFILE}

STS Role On Linked Bucket Grants GetObject On Source Bucket
    # Same-volume linked buckets: role permissions on the linked bucket must authorize
    # key access on the source bucket when no inline session policy is supplied.
    Kinit test user               ${ICEBERG_SVC_CATALOG_USER}   ${ICEBERG_SVC_CATALOG_USER}.keytab
    Assume Role And Configure STS Profile                       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${STS_LINK_BUCKET_ROLE_ARN}
    Head Bucket Should Succeed    ${STS_LINK_BUCKET_LINKED}
    Get Object Should Succeed     ${STS_LINK_BUCKET_LINKED}     ${STS_LINK_BUCKET_TESTFILE}

STS Session Policy On Chained Linked Bucket Grants GetObject On Source Bucket
    # Chained linked buckets (source <- intermediate <- final): session policy scoped to the final
    # linked bucket must also authorize ListBucket and GetObject on the source bucket.
    Kinit test user               ${ICEBERG_SVC_CATALOG_USER}   ${ICEBERG_SVC_CATALOG_USER}.keytab
    ${session_policy} =           Set Variable                  {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:ListBucket","s3:GetObject"],"Resource":["arn:aws:s3:::${STS_LINK_BUCKET_CHAIN_FINAL}","arn:aws:s3:::${STS_LINK_BUCKET_CHAIN_FINAL}/*"]}]}
    Assume Role And Configure STS Profile                       policy_json=${session_policy}  perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${STS_LINK_BUCKET_ROLE_ARN}
    Head Bucket Should Succeed    ${STS_LINK_BUCKET_CHAIN_FINAL}
    Get Object Should Succeed     ${STS_LINK_BUCKET_CHAIN_FINAL}            ${STS_LINK_BUCKET_CHAIN_TESTFILE}

STS Role On Chained Linked Bucket Grants GetObject On Source Bucket
    # Chained linked buckets: role permissions on the final linked bucket must authorize
    # key access on the source bucket when no inline session policy is supplied.
    Kinit test user               ${ICEBERG_SVC_CATALOG_USER}   ${ICEBERG_SVC_CATALOG_USER}.keytab
    Assume Role And Configure STS Profile                       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${STS_LINK_BUCKET_ROLE_ARN}
    Head Bucket Should Succeed    ${STS_LINK_BUCKET_CHAIN_FINAL}
    Get Object Should Succeed     ${STS_LINK_BUCKET_CHAIN_FINAL}            ${STS_LINK_BUCKET_CHAIN_TESTFILE}

Get Caller Identity With Permanent Credentials Should Succeed
    Configure AWS Profile         permanent  ${PERMANENT_ACCESS_KEY_ID}  ${PERMANENT_SECRET_KEY}
    ${json}  ${account}  ${arn}  ${userId} =                    Get Caller Identity    permanent
    Should Be Equal               ${account}                    123456789012
    ${principal} =                Execute                       klist | awk '/Default principal/ {print $3}'
    Should Be Equal               ${userId}                     ${principal}
    Should Be Equal               ${arn}                        arn:aws:iam::123456789012:user/${ICEBERG_SVC_CATALOG_USER}

Get Caller Identity With STS Credentials Should Succeed
    Assume Role And Configure STS Profile                       perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ${json}  ${account}  ${arn}  ${userId} =                    Get Caller Identity    sts
    Should Be Equal               ${account}                    123456789012
    Should Be Equal               ${userId}                     ${STS_ASSUMED_ROLE_ID}
    Should Be Equal               ${arn}                        ${STS_ASSUMED_ROLE_USER_ARN}

Get Caller Identity Ignores Extra Parameters
    # curl 7.76.1 produces an invalid SigV4 signature for STS GET requests with --get --data-urlencode.
    ${extra_curl_params} =        Set Variable                  --data-urlencode "RoleArn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}" --data-urlencode "RoleSessionName=${ROLE_SESSION_NAME}" --data-urlencode "DurationSeconds=3600"
    ${output} =                   Get Caller Identity Using Curl  ${PERMANENT_ACCESS_KEY_ID}  ${PERMANENT_SECRET_KEY}  extra_curl_params=${extra_curl_params}
    Should Contain                ${output}                     123456789012
    @{http_codes} =               Get Regexp Matches            ${output}    (?m)^HTTP/[0-9.]+ ([0-9]{3})    1
    ${code_count} =               Get Length                    ${http_codes}
    Should Be True                ${code_count} > 0             Expected to find an HTTP status code in curl output, but none was found.
    ${http_code} =                Get From List                 ${http_codes}    -1
    Should Be Equal As Strings    ${http_code}                  200

Get Caller Identity Rejects Missing Version
    Get Caller Identity Should Fail                             InvalidAction

Get Caller Identity Rejects Invalid Version
    Get Caller Identity Should Fail                             InvalidAction    api_version=2020-01-01

Expired STS temporary credentials must return ExpiredToken on S3 APIs
    ${dummy_mpu_upload_id} =      Set Variable                  dummyExpiredStsMpuUploadId01

    Expired STS Token Credentials Should Be Available
    Configure Expired STS Token S3 Profile

    Execute S3api Expect Expired Token                          list-buckets --output json
    Execute S3api Expect Expired Token Head Operation           head-bucket --bucket ${ICEBERG_BUCKET_OBS}    HeadBucket
    Execute S3api Expect Expired Token                          list-objects-v2 --bucket ${ICEBERG_BUCKET_OBS} --output json
    Execute S3api Expect Expired Token                          list-objects --bucket ${ICEBERG_BUCKET_OBS} --output json
    Execute S3api Expect Expired Token                          list-object-versions --bucket ${ICEBERG_BUCKET_OBS} --output json
    Execute S3api Expect Expired Token                          get-object --bucket ${ICEBERG_BUCKET_OBS} --key ${ICEBERG_BUCKET_TESTFILE} ${TEMP_DIR}/expired-sts-token-get-object.out

    Create File                   ${TEMP_DIR}/expired-sts-token-put-object-body.txt    expired sts token put body

    Execute S3api Expect Expired Token                          put-object --bucket ${ICEBERG_BUCKET_OBS} --key sts-expired-sts-token-put.txt --body ${TEMP_DIR}/expired-sts-token-put-object-body.txt
    Execute S3api Expect Expired Token Head Operation           head-object --bucket ${ICEBERG_BUCKET_OBS} --key ${ICEBERG_BUCKET_TESTFILE}    HeadObject
    Execute S3api Expect Expired Token                          delete-object --bucket ${ICEBERG_BUCKET_OBS} --key sts-expired-sts-token-delete-marker.txt
    Execute S3api Expect Expired Token                          delete-objects --bucket ${ICEBERG_BUCKET_OBS} --delete 'Objects=[{Key=sts-expired-sts-token-delete-objects-marker.txt}],Quiet=false'

    ${bucket_suffix} =            Generate Random String        8   [LOWER]
    ${exp_bucket} =               Set Variable                  sts-bucket-expired-sts-token-${bucket_suffix}

    Execute S3api Expect Expired Token                          create-bucket --bucket ${exp_bucket}
    Execute S3api Expect Expired Token                          delete-bucket --bucket ${exp_bucket}
    Execute S3api Expect Expired Token                          get-bucket-acl --bucket ${ICEBERG_BUCKET_OBS}
    Execute S3api Expect Expired Token                          put-bucket-acl --bucket ${ICEBERG_BUCKET_OBS} --grant-read ''
    Execute S3api Expect Expired Token                          list-multipart-uploads --bucket ${ICEBERG_BUCKET_OBS}
    Execute S3api Expect Expired Token                          create-multipart-upload --bucket ${ICEBERG_BUCKET_OBS} --key sts-expired-sts-token-mpu.txt
    Execute S3api Expect Expired Token                          upload-part --bucket ${ICEBERG_BUCKET_OBS} --key sts-expired-sts-token-mpu.txt --part-number 1 --body ${TEMP_DIR}/expired-sts-token-put-object-body.txt --upload-id ${dummy_mpu_upload_id}
    Execute S3api Expect Expired Token                          upload-part-copy --bucket ${ICEBERG_BUCKET_OBS} --key sts-expired-sts-token-mpu-copy.txt --part-number 1 --upload-id ${dummy_mpu_upload_id} --copy-source ${ICEBERG_BUCKET_OBS}/${ICEBERG_BUCKET_TESTFILE}
    Execute S3api Expect Expired Token                          list-parts --bucket ${ICEBERG_BUCKET_OBS} --key sts-expired-sts-token-mpu.txt --upload-id ${dummy_mpu_upload_id}
    Execute S3api Expect Expired Token                          abort-multipart-upload --bucket ${ICEBERG_BUCKET_OBS} --key sts-expired-sts-token-mpu.txt --upload-id ${dummy_mpu_upload_id}
    Execute S3api Expect Expired Token                          complete-multipart-upload --bucket ${ICEBERG_BUCKET_OBS} --key sts-expired-sts-token-mpu.txt --upload-id ${dummy_mpu_upload_id} --multipart-upload '{"Parts":[{"ETag":"d41d8cd98f00b204e9800998ecf8427e","PartNumber":1}]}'
    Execute S3api Expect Expired Token                          copy-object --bucket ${ICEBERG_BUCKET_OBS} --copy-source ${ICEBERG_BUCKET_OBS}/${ICEBERG_BUCKET_TESTFILE} --key sts-expired-sts-token-copy-dest.txt
    Execute S3api Expect Expired Token                          get-object-tagging --bucket ${ICEBERG_BUCKET_OBS} --key ${ICEBERG_BUCKET_TESTFILE}
    Execute S3api Expect Expired Token                          put-object-tagging --bucket ${ICEBERG_BUCKET_OBS} --key ${ICEBERG_BUCKET_TESTFILE} --tagging '{"TagSet":[{"Key":"tag-key-expired-sts-token","Value":"tag-value-expired-sts-token"}]}'
    Execute S3api Expect Expired Token                          delete-object-tagging --bucket ${ICEBERG_BUCKET_OBS} --key ${ICEBERG_BUCKET_TESTFILE}
    Execute S3api Expect Expired Token                          get-bucket-tagging --bucket ${ICEBERG_BUCKET_OBS}
    Execute S3api Expect Expired Token                          put-bucket-tagging --bucket ${ICEBERG_BUCKET_OBS} --tagging '${STS_BUCKET_TAGGING_JSON}'
    Execute S3api Expect Expired Token                          delete-bucket-tagging --bucket ${ICEBERG_BUCKET_OBS}
    Execute S3api Expect Expired Token                          get-bucket-lifecycle-configuration --bucket ${ICEBERG_BUCKET_OBS}
    Execute S3api Expect Expired Token                          put-bucket-lifecycle-configuration --bucket ${ICEBERG_BUCKET_OBS} --lifecycle-configuration '${STS_LIFECYCLE_JSON}'
    Execute S3api Expect Expired Token                          delete-bucket-lifecycle --bucket ${ICEBERG_BUCKET_OBS}
    Execute S3api Expect Expired Token                          get-object-attributes --bucket ${ICEBERG_BUCKET_OBS} --key ${ICEBERG_BUCKET_TESTFILE} --object-attributes ETag

Revoking Permanent User Must Revoke Existing Session Token
    [Teardown]    Run Keywords    Kinit test user    ${ICEBERG_SVC_CATALOG_USER}    ${ICEBERG_SVC_CATALOG_USER}.keytab
    ...    AND    Execute    ozone s3 revokesecret -y -u ${PERMANENT_ACCESS_KEY_ID} ${OM_HA_PARAM}
    # Create session tokens for both buckets, verify they work, then revoke permanent user secret and verify both fail.
    Assume Role And Get Temporary Credentials                   perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    Set Test Variable             ${OBS_STS_ACCESS_KEY_ID}      ${STS_ACCESS_KEY_ID}
    Set Test Variable             ${OBS_STS_SECRET_KEY}         ${STS_SECRET_KEY}
    Set Test Variable             ${OBS_STS_SESSION_TOKEN}      ${STS_SESSION_TOKEN}
    Configure STS Profile         ${OBS_STS_ACCESS_KEY_ID}  ${OBS_STS_SECRET_KEY}  ${OBS_STS_SESSION_TOKEN}
    Get Object Should Succeed     ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}

    Assume Role And Get Temporary Credentials                   perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
    Set Test Variable             ${FSO_STS_ACCESS_KEY_ID}      ${STS_ACCESS_KEY_ID}
    Set Test Variable             ${FSO_STS_SECRET_KEY}         ${STS_SECRET_KEY}
    Set Test Variable             ${FSO_STS_SESSION_TOKEN}      ${STS_SESSION_TOKEN}
    Configure STS Profile         ${FSO_STS_ACCESS_KEY_ID}  ${FSO_STS_SECRET_KEY}  ${FSO_STS_SESSION_TOKEN}
    Get Object Should Succeed     ${ICEBERG_BUCKET_FSO}  ${ICEBERG_BUCKET_TESTFILE}

    # Log in again as user who owns the ${PERMANENT_ACCESS_KEY_ID} so we can issue revokesecret command.
    Kinit test user               ${ICEBERG_SVC_CATALOG_USER}   ${ICEBERG_SVC_CATALOG_USER}.keytab
    Execute                       ozone s3 revokesecret -y -u ${PERMANENT_ACCESS_KEY_ID} ${OM_HA_PARAM}

    # Session tokens must no longer work.
    Configure STS Profile         ${OBS_STS_ACCESS_KEY_ID}  ${OBS_STS_SECRET_KEY}  ${OBS_STS_SESSION_TOKEN}
    Get Object Should Fail        ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
    Configure STS Profile         ${FSO_STS_ACCESS_KEY_ID}  ${FSO_STS_SECRET_KEY}  ${FSO_STS_SESSION_TOKEN}
    Get Object Should Fail        ${ICEBERG_BUCKET_FSO}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied

    # Recreating the permanent secret must not restore the existing session tokens.
    ${output} =                   Execute                       ozone s3 getsecret -u ${PERMANENT_ACCESS_KEY_ID} ${OM_HA_PARAM}
    ${secretKey} =                Get Regexp Matches            ${output}     (?<=awsSecret=).*
    Set Test Variable             ${PERMANENT_SECRET_KEY}       ${secretKey[0]}
    Configure STS Profile         ${OBS_STS_ACCESS_KEY_ID}  ${OBS_STS_SECRET_KEY}  ${OBS_STS_SESSION_TOKEN}
    Get Object Should Fail        ${ICEBERG_BUCKET_OBS}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied
    Configure STS Profile         ${FSO_STS_ACCESS_KEY_ID}  ${FSO_STS_SECRET_KEY}  ${FSO_STS_SESSION_TOKEN}
    Get Object Should Fail        ${ICEBERG_BUCKET_FSO}  ${ICEBERG_BUCKET_TESTFILE}  AccessDenied

    # Newly issued session tokens must work with the recreated permanent secret.
    FOR    ${bucket}    ${role_arn}    IN
    ...    ${ICEBERG_BUCKET_OBS}    ${ICEBERG_ALL_ACCESS_ROLE_OBS_ARN}
    ...    ${ICEBERG_BUCKET_FSO}    ${ICEBERG_ALL_ACCESS_ROLE_FSO_ARN}
        Assume Role And Configure STS Profile                   perm_access_key_id=${PERMANENT_ACCESS_KEY_ID}  perm_secret_key=${PERMANENT_SECRET_KEY}  role_arn=${role_arn}
        Get Object Should Succeed    ${bucket}  ${ICEBERG_BUCKET_TESTFILE}
    END
