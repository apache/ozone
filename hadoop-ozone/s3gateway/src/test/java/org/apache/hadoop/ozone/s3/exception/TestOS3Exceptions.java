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

package org.apache.hadoop.ozone.s3.exception;

import static java.net.HttpURLConnection.HTTP_BAD_REQUEST;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.when;

import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.xml.bind.annotation.XmlElement;
import org.apache.hadoop.ozone.s3.RequestIdentifier;
import org.apache.hadoop.ozone.web.utils.OzoneUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/**
 * This class tests OS3Exception and OS3ExceptionMapper.
 */
@ExtendWith(MockitoExtension.class)
public class TestOS3Exceptions {

  @Mock
  private RequestIdentifier requestIdentifier;

  @InjectMocks
  private OS3ExceptionMapper exceptionMapper;

  @Test
  public void testOS3Exceptions() {
    OS3Exception ex = S3ErrorTable.newError(S3ErrorTable.ACCESS_DENIED, "bucket");
    ex.setRequestId(OzoneUtils.getRequestID());
    String val = ex.toXml();
    String formatString = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>%n" +
        "<Error>%n" +
        "  <Code>%s</Code>%n" +
        "  <Message>%s</Message>%n" +
        "  <Resource>%s</Resource>%n" +
        "  <RequestId>%s</RequestId>%n" +
        "</Error>%n";
    String expected = String.format(formatString, ex.getCode(),
        ex.getErrorMessage(), ex.getResource(),
        ex.getRequestId());
    assertEquals(expected, val);
    assertThat(val).doesNotContain("<Condition", "<Header", "<ArgumentName", "<Key", "<additionalMessage");
  }

  @Test
  public void testResponseContentType() {
    when(requestIdentifier.getRequestId()).thenReturn("request-id");
    OS3Exception exception = S3ErrorTable.newError(
        S3ErrorTable.ACCESS_DENIED, "bucket");

    Response response = exceptionMapper.toResponse(exception);

    assertEquals(MediaType.APPLICATION_XML_TYPE, response.getMediaType());
  }

  /**
   * AWS S3 returns HTTP 400 Bad Request for ExpiredToken (not 403).
   */
  @Test
  public void testExpiredTokenUsesBadRequestHttpStatus() {
    assertEquals(HTTP_BAD_REQUEST, S3ErrorTable.EXPIRED_TOKEN.getHttpCode());
    final OS3Exception fromTable = S3ErrorTable.newError(S3ErrorTable.EXPIRED_TOKEN, "resource");
    assertEquals(HTTP_BAD_REQUEST, fromTable.getHttpCode());
  }

  @Test
  public void testOS3ExceptionWithToken0() {
    final OS3Exception ex = S3ErrorTable.newError(S3ErrorTable.EXPIRED_TOKEN, "resource");
    ex.setRequestId(OzoneUtils.getRequestID());
    ex.setHostId(OzoneUtils.getRequestID());
    ex.setToken0("token-value");

    final String val = ex.toXml();
    final String formatString = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>%n" +
        "<Error>%n" +
        "  <Code>%s</Code>%n" +
        "  <Message>%s</Message>%n" +
        "  <Resource>%s</Resource>%n" +
        "  <RequestId>%s</RequestId>%n" +
        "  <HostId>%s</HostId>%n" +
        "  <Token-0>%s</Token-0>%n" +
        "</Error>%n";
    final String expected = String.format(formatString, ex.getCode(), ex.getErrorMessage(), ex.getResource(),
        ex.getRequestId(), ex.getHostId(), ex.getToken0());
    assertEquals(expected, val);
  }

  @Test
  public void testFallbackXmlWithDetails() {
    OS3Exception error = fallbackError(S3ErrorTable.NO_SUCH_KEY, "a&b");
    error.withMessage("message & detail").withCondition("If-Match").withArgumentName("If-Match");
    error.setRequestId("request");
    error.setHostId("host");
    error.setToken0("token");

    String expected = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error>"
        + "<Code>NoSuchKey</Code><Message>message &amp; detail</Message>"
        + "<Resource>a&amp;b</Resource><RequestId>request</RequestId>"
        + "<HostId>host</HostId><Token-0>token</Token-0><Condition>If-Match</Condition>"
        + "<Key>a&amp;b</Key><ArgumentName>If-Match</ArgumentName></Error>";
    assertEquals(expected, error.toXml());
  }

  @Test
  public void testFallbackXmlWithoutDetails() {
    OS3Exception error = fallbackError(S3ErrorTable.ACCESS_DENIED, "");
    error.setHostId("");
    error.setToken0("");
    error.withKey("").withCondition("");

    String expected = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error>"
        + "<Code>AccessDenied</Code><Message>" + error.getErrorMessage() + "</Message>"
        + "<Resource></Resource><RequestId>null</RequestId></Error>";
    assertEquals(expected, error.toXml());
  }

  private OS3Exception fallbackError(S3ErrorTable code, String resource) {
    return new OS3Exception(code, null, resource) {
      @XmlElement(name = "Broken")
      public String getBroken() {
        throw new IllegalStateException("Force XML serialization fallback");
      }
    };
  }

}
