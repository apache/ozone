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

package org.apache.hadoop.ozone.s3.endpoint;

import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ARGUMENT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NOT_IMPLEMENTED;
import static org.junit.jupiter.api.Assertions.assertEquals;

import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Test static utility methods of the ObjectEndpoint.
 */
public class TestObjectEndpoint {

  @Test
  public void parseSourceHeader() throws OS3Exception {
    CopySource copySource = ObjectEndpoint.parseSourceHeader("bucket1/key1");
    assertEquals("bucket1", copySource.bucket());
    assertEquals("key1", copySource.key());
  }

  @Test
  public void parseSourceHeaderWithPrefix() throws OS3Exception {
    CopySource copySource = ObjectEndpoint.parseSourceHeader("/bucket1/key1");
    assertEquals("bucket1", copySource.bucket());
    assertEquals("key1", copySource.key());
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "?versionId=null"})
  public void parseSourceHeaderWithEncodedQuestionMark(String query) throws OS3Exception {
    CopySource copySource = ObjectEndpoint.parseSourceHeader("/bucket1/dir/key%3FversionId%3Dabc" + query);
    assertEquals("bucket1", copySource.bucket());
    assertEquals("dir/key?versionId=abc", copySource.key());
  }

  @ParameterizedTest
  @ValueSource(strings = {"versionId=abc", "other=value&versionId=abc"})
  public void parseSourceHeaderWithUnsupportedVersionId(String query) {
    assertErrorResponse(NOT_IMPLEMENTED, () -> ObjectEndpoint.parseSourceHeader("bucket1/key1?" + query));
  }

  @ParameterizedTest
  @ValueSource(strings = {"versionId=", "versionId"})
  public void parseSourceHeaderWithEmptyVersionId(String query) {
    assertErrorResponse(INVALID_ARGUMENT, () -> ObjectEndpoint.parseSourceHeader("bucket1/key1?" + query));
  }

}
