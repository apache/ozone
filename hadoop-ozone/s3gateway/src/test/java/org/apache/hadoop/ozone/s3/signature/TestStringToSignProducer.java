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

package org.apache.hadoop.ozone.s3.signature;

import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_HEADER;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.REQUEST_TIME_TOO_SKEWED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.S3_AUTHINFO_CREATION_ERROR;
import static org.apache.hadoop.ozone.s3.signature.SignatureProcessor.DATE_FORMATTER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.UNSIGNED_PAYLOAD;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Stream;
import javax.ws.rs.container.ContainerRequestContext;
import javax.ws.rs.core.MultivaluedHashMap;
import javax.ws.rs.core.MultivaluedMap;
import javax.ws.rs.core.UriInfo;
import org.apache.commons.codec.binary.Hex;
import org.apache.hadoop.ozone.s3.HeaderPreprocessor;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.signature.AWSSignatureProcessor.LowerCaseKeyStringMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Test string2sign creation.
 */
public class TestStringToSignProducer {

  private static final String DATETIME = StringToSignProducer.TIME_FORMATTER.
          format(LocalDateTime.now(ZoneOffset.UTC));

  @Test
  public void testHash() throws Exception {
    final String expectedAbc =
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    final String expectedXyz =
        "3608bca1e44ea6c4d268eb6db02260269892c0b42b86bbf1e77a6fa16c3c9282";

    ExecutorService executor = Executors.newFixedThreadPool(3);
    try {
      List<Future<?>> futures = new ArrayList<>();
      for (int i = 0; i < 3; i++) {
        futures.add(executor.submit(() -> {
          assertEquals(expectedAbc, StringToSignProducer.hash("abc"));
          assertEquals(expectedAbc, StringToSignProducer.hash("abc"));
          assertEquals(expectedXyz, StringToSignProducer.hash("xyz"));
          return null;
        }));
      }
      for (Future<?> future : futures) {
        future.get();
      }
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void test() throws Exception {

    LowerCaseKeyStringMap headers = new LowerCaseKeyStringMap();
    headers.put("Content-Length", "123");
    headers.put("Host", "0.0.0.0:9878");
    headers.put("X-AMZ-Content-Sha256", "Content-SHA");
    headers.put("X-AMZ-Date", DATETIME);
    headers.put("Content-Type", "ozone/mpu");
    headers.put(HeaderPreprocessor.ORIGINAL_CONTENT_TYPE, "streaming");

    String canonicalRequest = "GET\n"
        + "/buckets\n"
        + "\n"
        + "host:0.0.0.0:9878\nx-amz-content-sha256:Content-SHA\n"
        + "x-amz-date:" + DATETIME + "\ncontent-type:streaming\n"
        + "\n"
        + "host;x-amz-content-sha256;x-amz-date;content-type\n"
        + "Content-SHA";

    String credentialDate = DATETIME.substring(0, 8);
    String authHeader =
        "AWS4-HMAC-SHA256 Credential=AKIAJWFJK62WUTKNFJJA/" + credentialDate
            + "/us-east-1"
            + "/s3/aws4_request, "
            + "SignedHeaders=host;x-amz-content-sha256;x-amz-date;"
            + "content-type, "
            + "Signature"
            +
            "=db81b057718d7c1b3b8dffa29933099551c51d787b3b13b9e0f9ebed45982bf2";

    headers.put("Authorization",
        authHeader);

    Map<String, String> queryParameters = new HashMap<>();

    final SignatureInfo signatureInfo =
        new AuthorizationV4HeaderParser(authHeader, DATETIME).parseSignature();
    signatureInfo.setPayloadHash("Content-SHA");
    signatureInfo.setUnfilteredURI("/buckets");

    headers.fixContentType();

    final String signatureBase =
        StringToSignProducer.createSignatureBase(
            signatureInfo,
            "GET",
            headers,
            queryParameters);

    MessageDigest md = MessageDigest.getInstance("SHA-256");
    md.update(canonicalRequest.getBytes(StandardCharsets.UTF_8));

    assertEquals("AWS4-HMAC-SHA256\n"
            + DATETIME + "\n"
            + credentialDate + "/us-east-1/s3/aws4_request\n"
            + Hex.encodeHexString(md.digest()).toLowerCase(),
        signatureBase, "String to sign is invalid");
  }

  private static Stream<Arguments> testUrlEncodeInCanonicalRequestInput() {
    return Stream.of(
        arguments("/bucket/a+b*c~d/foo bar", "/bucket/a%2Bb%2Ac~d/foo%20bar"),
        arguments("", ""),
        arguments("/", "/"),
        arguments("//", "//"),
        arguments("/bucket/", "/bucket/"),
        arguments("//bucket/key", "//bucket/key"),
        arguments("/bucket//key/", "/bucket//key/"),
        arguments("/bucket/a/.././b", "/bucket/a/.././b"),
        arguments("bucket/key", "bucket/key"),
        // A literal %2F in the decoded path corresponds to %252F in the wire path.
        arguments("/bucket/a%2Fb", "/bucket/a%252Fb"),
        arguments("/bucket/雪/😀", "/bucket/%E9%9B%AA/%F0%9F%98%80"),
        arguments("/bucket/?#", "/bucket/%3F%23")
    );
  }

  @ParameterizedTest
  @MethodSource("testUrlEncodeInCanonicalRequestInput")
  public void testUrlEncodeInCanonicalRequest(String uri, String expectedCanonicalUri) {
    final Map<String, String> headers = new HashMap<>();
    headers.put("host", "example.com");
    headers.put("x-amz-content-sha256", UNSIGNED_PAYLOAD);
    headers.put("x-amz-date", DATETIME);

    final Map<String, String> queryParams = new HashMap<>();
    queryParams.put("q+1*2~3", "v 4*5~6");

    final String canonicalRequest = StringToSignProducer.buildCanonicalRequest(
        "GET", uri, "host;x-amz-content-sha256;x-amz-date",
        headers, queryParams, UNSIGNED_PAYLOAD);

    assertEquals(
        "GET\n"
            + expectedCanonicalUri + "\n"
            + "q%2B1%2A2~3=v%204%2A5~6\n"
            + "host:example.com\n"
            + "x-amz-content-sha256:" + UNSIGNED_PAYLOAD + "\n"
            + "x-amz-date:" + DATETIME + "\n"
            + "\n"
            + "host;x-amz-content-sha256;x-amz-date\n"
            + UNSIGNED_PAYLOAD,
        canonicalRequest);
  }

  /**
   * A client reaching the gateway over IPv6 signs the bracketed Host header as
   * it sent it, so the string to sign has to carry that value through
   * unchanged: splitting the address on its colons would produce a different
   * canonical request and reject every request. Nothing in the signing path
   * reads the Host today, so this pins that rather than guarding a change.
   */
  @ParameterizedTest
  @ValueSource(strings = {"[::1]:9878", "[2001:db8::1]:9878", "[::1]"})
  public void testIPv6HostInStringToSign(String host) throws Exception {
    String signedHeaders = "host;x-amz-content-sha256;x-amz-date";
    String credentialScope = DATETIME.substring(0, 8)
        + "/us-east-1/s3/aws4_request";
    String authHeader = "AWS4-HMAC-SHA256 Credential=ozone/" + credentialScope
        + ", SignedHeaders=" + signedHeaders
        + ", Signature=db81b057718d7c1b3b8"
        + "dffa29933099551c51d787b3b13b9e0f9ebed45982bf2";

    MultivaluedMap<String, String> headerMap = new MultivaluedHashMap<>();
    headerMap.putSingle("Authorization", authHeader);
    headerMap.putSingle("Host", host);
    headerMap.putSingle("X-Amz-Content-Sha256", "Content-SHA");
    headerMap.putSingle("X-Amz-Date", DATETIME);

    // Path style request: the bucket and key stay in the URI, as they do for a
    // client that cannot use virtual host style against an address literal.
    ContainerRequestContext context = setupContext(
        new URI("http://" + host + "/mybucket/mykey"),
        "GET",
        headerMap,
        new MultivaluedHashMap<>());
    SignatureInfo signatureInfo = new AuthorizationV4HeaderParser(
        authHeader, DATETIME).parseSignature();
    signatureInfo.setPayloadHash("Content-SHA");
    signatureInfo.setUnfilteredURI("/mybucket/mykey");

    String canonicalRequest = "GET\n"
        + "/mybucket/mykey\n"
        + "\n"
        + "host:" + host + "\n"
        + "x-amz-content-sha256:Content-SHA\n"
        + "x-amz-date:" + DATETIME + "\n"
        + "\n"
        + signedHeaders + "\n"
        + "Content-SHA";
    MessageDigest md = MessageDigest.getInstance("SHA-256");
    md.update(canonicalRequest.getBytes(StandardCharsets.UTF_8));

    assertEquals("AWS4-HMAC-SHA256\n"
            + DATETIME + "\n"
            + credentialScope + "\n"
            + Hex.encodeHexString(md.digest()).toLowerCase(),
        StringToSignProducer.createSignatureBase(signatureInfo, context),
        "String to sign is invalid");
  }

  private ContainerRequestContext setupContext(
      URI uri,
      String method,
      MultivaluedMap<String, String> headerMap,
      MultivaluedMap<String, String> queryMap) {
    ContainerRequestContext context =
        mock(ContainerRequestContext.class);
    UriInfo uriInfo = mock(UriInfo.class);

    when(uriInfo.getRequestUri()).thenReturn(uri);
    when(uriInfo.getQueryParameters()).thenReturn(queryMap);

    when(context.getUriInfo()).thenReturn(uriInfo);
    when(context.getMethod()).thenReturn(method);
    when(context.getHeaders()).thenReturn(headerMap);

    return context;
  }

  private static Stream<Arguments> testValidateRequestHeadersInput() {
    String authHeader = "AWS4-HMAC-SHA256 Credential=ozone/"
        + DATE_FORMATTER.format(LocalDate.now(ZoneOffset.UTC))
        + "/us-east-1/s3/aws4_request, "
        + "SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date,"
        + " Signature=db81b057718d7c1b3b8"
        + "dffa29933099551c51d787b3b13b9e0f9ebed45982bf2";

    // Well-formed request headers
    MultivaluedMap<String, String> headersMap1 =
        new MultivaluedHashMap<>();
    headersMap1.putSingle("Authorization", authHeader);
    headersMap1.putSingle("Content-Type", "application/octet-stream");
    headersMap1.putSingle("Host", "0.0.0.0:9878");
    headersMap1.putSingle("X-Amz-Content-Sha256", "Content-SHA");
    headersMap1.putSingle("X-Amz-Date", DATETIME);
    //Missing X-Amz-Date Header
    MultivaluedMap<String, String> headersMap2 =
        new MultivaluedHashMap<String, String>(headersMap1);
    headersMap2.remove("X-Amz-Date");
    // Invalid X-Amz-Date format
    MultivaluedMap<String, String> headersMap3 =
        new MultivaluedHashMap<String, String>(headersMap1);
    headersMap3.remove("X-Amz-Date");
    headersMap3.putSingle("X-Amz-Date", LocalDateTime.now().toString());
    // Expired X-Amz-Date (more than 15 minutes in the past)
    MultivaluedMap<String, String> headersMap4 =
        new MultivaluedHashMap<String, String>(headersMap1);
    headersMap4.remove("X-Amz-Date");
    headersMap4.putSingle("X-Amz-Date", StringToSignProducer.TIME_FORMATTER.
        format(LocalDateTime.now(ZoneOffset.UTC).minusMinutes(16)));
    // X-Amz-Date too far in the future (more than 15 minutes)
    MultivaluedMap<String, String> headersMap5 =
        new MultivaluedHashMap<String, String>(headersMap1);
    headersMap5.remove("X-Amz-Date");
    headersMap5.putSingle("X-Amz-Date", StringToSignProducer.TIME_FORMATTER.
        format(LocalDateTime.now(ZoneOffset.UTC).plusMinutes(16)));
    // Missing X-Amz-Content-Sha256
    MultivaluedMap<String, String> headersMap6 =
        new MultivaluedHashMap<String, String>(headersMap1);
    headersMap6.remove("X-Amz-Content-Sha256");

    return Stream.of(
        arguments(headersMap1, "success"),
        arguments(headersMap2, MALFORMED_HEADER.getCode()),
        arguments(headersMap3, MALFORMED_HEADER.getCode()),
        arguments(headersMap4, REQUEST_TIME_TOO_SKEWED.getCode()),
        arguments(headersMap5, REQUEST_TIME_TOO_SKEWED.getCode()),
        arguments(headersMap6, S3_AUTHINFO_CREATION_ERROR.getCode())
    );
  }

  @ParameterizedTest
  @MethodSource("testValidateRequestHeadersInput")
  public void testValidateRequestHeaders(
      MultivaluedMap<String, String> headerMap,
      String expectedResult)
      throws Exception {
    String actualResult = "success";
    ContainerRequestContext context = setupContext(
        new URI("https://0.0.0.0:9878/"),
        "GET",
        headerMap,
        new MultivaluedHashMap<>());
    try {
      SignatureInfo signatureInfo = new AuthorizationV4HeaderParser(
          headerMap.getFirst("Authorization"),
          headerMap.getFirst("X-Amz-Date")).parseSignature();
      signatureInfo.setUnfilteredURI("/");
      StringToSignProducer.createSignatureBase(signatureInfo, context);
    } catch (MalformedResourceException e) {
      if (REQUEST_TIME_TOO_SKEWED.equals(e.getErrorCode())) {
        actualResult = REQUEST_TIME_TOO_SKEWED.getCode();
      } else {
        actualResult = MALFORMED_HEADER.getCode();
      }
    } catch (OS3Exception e) {
      actualResult = e.getCode();
    }

    assertEquals(expectedResult, actualResult);
  }

  private static Stream<Arguments> testValidateCanonicalHeadersInput() {
    return Stream.of(
        // Well-formed signed headers
        arguments("content-type;host;x-amz-content-sha256;" +
                "x-amz-date;x-amz-security-token",
            "success"),
        // No host signed header
        arguments("content-type;x-amz-content-sha256;" +
                "x-amz-date;x-amz-security-token",
            S3_AUTHINFO_CREATION_ERROR.getCode()),
        // Missing x-amz-* i.e., x-amz-security-token signed header
        arguments("content-type;host;x-amz-content-sha256;x-amz-date",
            S3_AUTHINFO_CREATION_ERROR.getCode()),
        // signed header missing in request headers
        arguments("content-type;dummy;host;x-amz-content-sha256;" +
                "x-amz-date;x-amz-security-token",
            S3_AUTHINFO_CREATION_ERROR.getCode())
    );
  }

  @ParameterizedTest
  @MethodSource("testValidateCanonicalHeadersInput")
  public void testValidateCanonicalHeaders(
      String signedHeaders,
      String expectedResult) throws Exception {
    String actualResult = "success";
    String authHeader = "AWS4-HMAC-SHA256 Credential=ozone/"
        + DATE_FORMATTER.format(LocalDate.now(ZoneOffset.UTC))
        + "/us-east-1/s3/aws4_request, "
        + "SignedHeaders=" + signedHeaders + ", "
        + "Signature=db81b057718d7c1b3b" +
        "8dffa29933099551c51d787b3b13b9e0f9ebed45982bf2";
    MultivaluedMap<String, String> headerMap = new MultivaluedHashMap<>();
    headerMap.putSingle("Authorization", authHeader);
    headerMap.putSingle("Content-Length", "123");
    headerMap.putSingle("content-type", "application/octet-stream");
    headerMap.putSingle("host", "0.0.0.0:9878");
    headerMap.putSingle("x-amz-content-sha256", "Content-SHA");
    headerMap.putSingle("x-amz-date", DATETIME);
    headerMap.putSingle("x-amz-security-token", "dummy");
    ContainerRequestContext context = setupContext(
        new URI("https://0.0.0.0:9878/"),
        "GET",
        headerMap,
        new MultivaluedHashMap<>());
    SignatureInfo signatureInfo = new AuthorizationV4HeaderParser(
        headerMap.getFirst("Authorization"),
        headerMap.getFirst("x-amz-date")).parseSignature();
    signatureInfo.setUnfilteredURI("/");

    try {
      StringToSignProducer.createSignatureBase(signatureInfo, context);
    } catch (OS3Exception e) {
      actualResult = e.getCode();
    }

    assertEquals(expectedResult, actualResult);
  }
}
