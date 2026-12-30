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

import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.SIGNATURE_DOES_NOT_MATCH;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;

import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Locale;
import javax.crypto.spec.SecretKeySpec;
import org.apache.commons.codec.DecoderException;
import org.apache.commons.codec.binary.Hex;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.security.HmacSha256;

/**
 * Verifies the per-chunk and trailing-header signatures of a SigV4 chunked upload
 * ({@code STREAMING-AWS4-HMAC-SHA256-PAYLOAD} and its trailer variant).
 * <p>
 * Each chunk signature is {@code hex(HMAC-SHA256(signingKey, stringToSign))},
 * where the string-to-sign is:
 * <pre>
 * AWS4-HMAC-SHA256-PAYLOAD\n
 * &lt;date-time&gt;\n
 * &lt;credential-scope&gt;\n
 * &lt;previous-signature&gt;\n
 * &lt;SHA-256("")&gt;\n
 * &lt;SHA-256(chunk-payload)&gt;
 * </pre>
 * The signatures are chained: the first chunk uses the request (seed) signature
 * as the previous signature, and each subsequent chunk uses the previous
 * chunk's computed signature. The signing key is the SigV4 signing key derived
 * from the caller's secret; it is provided by the caller so that the S3 Gateway
 * does not have to handle the secret directly (see HDDS-15140).
 *
 * @see <a href="https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-streaming.html">
 *     Signature Calculation: Transfer Payload in Multiple Chunks</a>
 */
public class ChunksValidator {

  private static final String CHUNK_STRING_TO_SIGN_ALGORITHM =
      "AWS4-HMAC-SHA256-PAYLOAD";
  private static final String TRAILER_STRING_TO_SIGN_ALGORITHM =
      "AWS4-HMAC-SHA256-TRAILER";
  private static final String NEWLINE = "\n";

  /** SHA-256 hex of the empty string (the hashed empty headers slot). */
  private static final String EMPTY_STRING_SHA256 =
      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

  /** The signing key is fixed for the request, so the key spec is built once instead of per chunk. */
  private final SecretKeySpec signingKey;
  private final String dateTime;
  private final String credentialScope;
  private final String resource;
  private String previousSignature;

  public ChunksValidator(byte[] signingKey, String dateTime,
      String credentialScope, String seedSignature, String resource) {
    this.signingKey = new SecretKeySpec(signingKey, HmacSha256.ALGORITHM);
    this.dateTime = dateTime;
    this.credentialScope = credentialScope;
    this.previousSignature = seedSignature;
    this.resource = resource;
  }

  /**
   * Verify one chunk and advance the signature chain.
   *
   * @param chunkSignature the signature parsed from the chunk header line. The chunk header pattern in
   *        {@link org.apache.hadoop.ozone.s3.SignedChunksInputStream} guarantees 64 hex characters.
   * @param payloadSha256Hex hex SHA-256 of the chunk payload
   * @throws OS3Exception if the computed signature does not match
   */
  public void validateChunk(String chunkSignature, String payloadSha256Hex)
      throws OS3Exception {
    String stringToSign = String.join(NEWLINE,
        CHUNK_STRING_TO_SIGN_ALGORITHM, dateTime, credentialScope,
        previousSignature, EMPTY_STRING_SHA256, payloadSha256Hex);
    validateSignature(chunkSignature, stringToSign);
    // The chain feeds this chunk's signature, in hex, into the next chunk's string-to-sign.
    // chunkSignature equals expected (verified above), so reuse it normalized to lower-case.
    previousSignature = chunkSignature.toLowerCase(Locale.ROOT);
  }

  /**
   * Verify the signature of the trailing headers and complete the signature chain.
   *
   * @param trailerSignature the signature from the {@code x-amz-trailer-signature} header
   * @param trailingHeadersSha256Hex SHA-256 of the canonical trailing headers
   * @throws OS3Exception if the computed signature does not match
   */
  public void validateTrailer(String trailerSignature, String trailingHeadersSha256Hex)
      throws OS3Exception {
    String stringToSign = String.join(NEWLINE,
        TRAILER_STRING_TO_SIGN_ALGORITHM, dateTime, credentialScope,
        previousSignature, trailingHeadersSha256Hex);
    validateSignature(trailerSignature, stringToSign);
  }

  private void validateSignature(String signature, String stringToSign) {
    byte[] decodedSignature;
    try {
      decodedSignature = Hex.decodeHex(signature);
    } catch (DecoderException ex) {
      throw newError(SIGNATURE_DOES_NOT_MATCH, resource);
    }
    byte[] expected = hmacSha256(stringToSign);
    // Constant-time comparison to avoid leaking the signature via timing. Decoding the hex also
    // makes the comparison case-insensitive, as the signature may be sent in either case.
    if (!MessageDigest.isEqual(expected, decodedSignature)) {
      throw newError(SIGNATURE_DOES_NOT_MATCH, resource);
    }
  }

  private byte[] hmacSha256(String msg) {
    try {
      return HmacSha256.sign(signingKey, msg);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(HmacSha256.ALGORITHM + " not available", e);
    } catch (InvalidKeyException e) {
      throw new IllegalStateException("Failed to compute " + HmacSha256.ALGORITHM, e);
    }
  }
}
