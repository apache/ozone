/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.ozone.om.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;

import org.junit.jupiter.api.Test;

class TestS3Auth {

  @Test
  void copiesAuthenticationWithReplacementAction() {
    final S3Auth s3Auth = new S3Auth("stringToSign", "signature", "accessId", "user");
    s3Auth.setSessionToken("session-token");
    s3Auth.setS3Action("GetObject");

    final S3Auth copy = s3Auth.withS3Action("PutObject");

    assertNotSame(s3Auth, copy);
    assertEquals("stringToSign", copy.getStringTosSign());
    assertEquals("signature", copy.getSignature());
    assertEquals("accessId", copy.getAccessID());
    assertEquals("user", copy.getUserPrincipal());
    assertEquals("session-token", copy.getSessionToken());
    assertEquals("PutObject", copy.getS3Action());
    assertEquals("GetObject", s3Auth.getS3Action());
  }
}
