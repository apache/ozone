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
Documentation       S3 Gateway resends a write over gRPC after its reply is lost, and OM finds it in its retry cache.
...                 Requires the S3 Gateway to use GrpcOmTransport.
Library             OperatingSystem
Resource            ../commonlib.robot
Resource            ../s3/commonawslib.robot
Resource            BytemanKeywords.robot
Test Timeout        5 minutes
Suite Setup         Setup s3 tests

*** Variables ***
${RULE}             /opt/hadoop/share/ozone/byteman/grpc-lose-commit-key-reply.btm
${LOST_REPLY_LOG}   /tmp/grpc-lost-commit-key-reply.log
${BUCKET}           generated

*** Test Cases ***
Put object after reply of CommitKey is lost
    ${key} =            Set Variable               grpc-lost-reply-${PREFIX}
                        Remove File                ${LOST_REPLY_LOG}
                        Execute                    echo "Randomtext" > /tmp/grpc-lost-reply
                        Add Byteman Rule           s3g    ${RULE}
    # Without the retry cache, the resent CommitKey fails with KEY_NOT_FOUND, as the first one removed the open key.
    # The AWS CLI must not repeat the PUT itself, so that only S3 Gateway resends the CommitKey.
    ${result} =         Run Keyword And Return Status    Execute    AWS_MAX_ATTEMPTS=1 aws s3api --endpoint-url ${ENDPOINT_URL} put-object --bucket ${BUCKET} --key ${key} --body /tmp/grpc-lost-reply
                        Remove Byteman Rule        s3g    ${RULE}
                        Should Be True             ${result}
    ${lost} =           Get File                   ${LOST_REPLY_LOG}
                        Should Contain             ${lost}    Lost reply of CommitKey ${key}
                        Execute AWSS3APICli        get-object --bucket ${BUCKET} --key ${key} /tmp/grpc-lost-reply.result
                        Compare files              /tmp/grpc-lost-reply    /tmp/grpc-lost-reply.result
