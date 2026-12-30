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
Documentation       S3 gateway test with aws cli
Library             OperatingSystem
Library             String
Library             ./presigned_url_helper.py
Resource            ../commonlib.robot
Resource            commonawslib.robot
Test Timeout        5 minutes
Suite Setup         Setup s3 tests

*** Variables ***
${ENDPOINT_URL}       http://s3g:9878
${OZONE_TEST}         true
${BUCKET}             generated

*** Test Cases ***
Presigned URL PUT Object
    [Documentation]    Test presigned URL PUT object
    Execute                  echo "Randomtext" > /tmp/testfile
    ${ACCESS_KEY} =          Execute    aws configure get aws_access_key_id
    ${SECRET_ACCESS_KEY} =   Execute    aws configure get aws_secret_access_key
    ${presigned_url}=        Generate Presigned Put Object Url    ${ACCESS_KEY}    ${SECRET_ACCESS_KEY}    ${BUCKET}    test-presigned-put    us-east-1    3600    ${EMPTY}    ${ENDPOINT_URL}
    ${SHA256} =              Compute Sha256 File    /tmp/testfile
    ${result} =              Execute    curl -X PUT -T "/tmp/testfile" -H "x-amz-content-sha256: ${SHA256}" "${presigned_url}"
    Should Not Contain       ${result}    Error
    ${head_result} =         Execute AWSS3ApiCli    head-object --bucket ${BUCKET} --key test-presigned-put
    Should Not Contain       ${head_result}    Error

Presigned URL PUT Object With Signed Query Conditions
    [Documentation]    HDDS-18192. Retrying a create-only PUT or a PUT with a stale ETag must leave the object unchanged.
    ${key} =     Generate Ozone String
    Verify Presigned Conditional Put    ${key}    If-None-Match    *          initial
    ${etag} =    Execute AWSS3ApiCli    head-object --bucket ${BUCKET} --key ${key} --query ETag --output text
    Verify Presigned Conditional Put    ${key}    If-Match         ${etag}    updated
    [Teardown]    Execute AWSS3ApiCli    delete-object --bucket ${BUCKET} --key ${key}

Presigned URL PUT Object using wrong x-amz-content-sha256
    [Documentation]    Test presigned URL PUT object with wrong x-amz-content-sha256
    Execute                  echo "Randomtext" > /tmp/testfile
    ${ACCESS_KEY} =          Execute    aws configure get aws_access_key_id
    ${SECRET_ACCESS_KEY} =   Execute    aws configure get aws_secret_access_key
    ${presigned_url}=        Generate Presigned Put Object Url    ${ACCESS_KEY}    ${SECRET_ACCESS_KEY}    ${BUCKET}    test-presigned-put-wrong-sha    us-east-1    3600    ${EMPTY}    ${ENDPOINT_URL}
    ${result} =              Execute    curl -X PUT -T "/tmp/testfile" -H "x-amz-content-sha256: 0000000000000000000000000000000000000000000000000000000000000000" "${presigned_url}"
    Should Contain           ${result}    <Code>XAmzContentSHA256Mismatch</Code>
    Should Contain           ${result}    The provided 'x-amz-content-sha256' header does not match the computed hash.
    ${head_result} =         Execute AWSS3APICli and ignore error    head-object --bucket ${BUCKET} --key test-presigned-put-wrong-sha
    Should contain           ${head_result}    404
    Should contain           ${head_result}    Not Found

Presigned URL PUT Object using malformed x-amz-content-sha256
    [Documentation]    Test presigned URL PUT object with malformed x-amz-content-sha256
    Execute                  echo "Randomtext" > /tmp/testfile
    ${ACCESS_KEY} =          Execute    aws configure get aws_access_key_id
    ${SECRET_ACCESS_KEY} =   Execute    aws configure get aws_secret_access_key
    ${presigned_url}=        Generate Presigned Put Object Url    ${ACCESS_KEY}    ${SECRET_ACCESS_KEY}    ${BUCKET}    test-presigned-put-malformed-sha    us-east-1    3600    ${EMPTY}    ${ENDPOINT_URL}
    ${result} =              Execute    curl -X PUT -T "/tmp/testfile" -H "x-amz-content-sha256: wronghash" "${presigned_url}"
    Should Contain           ${result}    <Code>InvalidArgument</Code>
    ${head_result} =         Execute AWSS3APICli and ignore error    head-object --bucket ${BUCKET} --key test-presigned-put-malformed-sha
    Should contain           ${head_result}    404
    Should contain           ${head_result}    Not Found

*** Keywords ***
Verify Presigned Conditional Put
    [Arguments]    ${key}    ${condition}    ${value}    ${content}
    ${query} =     Create Dictionary    ${condition}=${value}
    ${url} =       Generate Presigned Put Object Url    bucket_name=${BUCKET}    object_key=${key}
    ...            endpoint_url=${ENDPOINT_URL}    query_params=${query}
    Should Contain    ${url}    X-Amz-Algorithm=AWS4-HMAC-SHA256
    Should Contain    ${url}    ${condition}=

    ${put} =       Set Variable    curl -sS -X PUT -H 'Content-Type: text/plain' -w '\%{http_code}' '${url}'
    ${status} =    Execute    ${put} --data-binary '${content}'
    Should Be Equal    ${status}    200
    ${retry} =     Execute    ${put} --data-binary 'replacement'
    Should End With    ${retry}    412
    Should Contain    ${retry}    <Code>PreconditionFailed</Code>
    ${stored} =    Execute AWSS3Cli    cp s3://${BUCKET}/${key} -
    Should Be Equal    ${stored}    ${content}
