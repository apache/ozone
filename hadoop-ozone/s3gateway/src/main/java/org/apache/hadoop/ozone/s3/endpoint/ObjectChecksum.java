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

import static org.apache.hadoop.ozone.OzoneConsts.ETAG;
import static org.apache.hadoop.ozone.s3.util.S3Consts.CHECKSUM_TYPE_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.RESERVED_USER_METADATA_KEY_PREFIX;

import java.io.InputStream;
import java.util.Base64;
import java.util.Map;
import javax.ws.rs.core.Response.ResponseBuilder;
import javax.xml.bind.annotation.XmlAccessType;
import javax.xml.bind.annotation.XmlAccessorType;
import javax.xml.bind.annotation.XmlElement;
import org.apache.commons.lang3.EnumUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.ozone.s3.AwsChunkedInputStream;
import org.apache.hadoop.ozone.s3.MultiDigestInputStream;
import org.apache.hadoop.ozone.s3.TrailerHeader;

/**
 * Checksum of a whole object, verified against the trailer of its PutObject request and stored in the key metadata.
 * Also the {@code Checksum} element of a GetObjectAttributes response.
 */
@XmlAccessorType(XmlAccessType.NONE)
public final class ObjectChecksum {

  /**
   * The key metadata that stores the checksum as {@code <algorithm>:<Base64 value>:<ETag>}. It must also be a valid
   * header name, because the gateways of older releases return it as {@code x-amz-meta-*}. A client can send it back to
   * them with other content, so the checksum is only valid for the content with this ETag.
   */
  static final String METADATA_KEY = RESERVED_USER_METADATA_KEY_PREFIX + "checksum-full-object";

  private static final String FULL_OBJECT = "FULL_OBJECT";

  private TrailerHeader algorithm;
  private String value;

  private ObjectChecksum() {
    // JAXB
  }

  private ObjectChecksum(TrailerHeader algorithm, String value) {
    this.algorithm = algorithm;
    this.value = value;
  }

  /**
   * Whether {@code name} is the key of the stored checksum. Clients can send it as user metadata after reading it from
   * a gateway of an older release, and some of them change its case.
   */
  static boolean isMetadataKey(String name) {
    return METADATA_KEY.equalsIgnoreCase(name);
  }

  /** @return the checksum verified while {@code body} was read, or null if it has no checksum trailer. */
  static ObjectChecksum fromBody(MultiDigestInputStream body) {
    InputStream chunks = body.getWrappedStream();
    byte[] checksum = chunks instanceof AwsChunkedInputStream
        ? ((AwsChunkedInputStream) chunks).getTrailerChecksum() : null;
    return checksum == null ? null : new ObjectChecksum(
        ((AwsChunkedInputStream) chunks).getTrailerHeader(), Base64.getEncoder().encodeToString(checksum));
  }

  /** @return the checksum stored for this content, or null if there is none or its algorithm is not known. */
  static ObjectChecksum fromMetadata(Map<String, String> metadata) {
    String[] stored = StringUtils.split(metadata.get(METADATA_KEY), ':');
    if (stored == null || stored.length != 3 || !stored[2].equals(metadata.get(ETAG))) {
      return null;
    }
    TrailerHeader algorithm = EnumUtils.getEnum(TrailerHeader.class, stored[0]);
    return algorithm == null || algorithm == TrailerHeader.NONE ? null : new ObjectChecksum(algorithm, stored[1]);
  }

  /** Stores the checksum verified while {@code body} was read, if any. Call after the ETag is stored. */
  static void store(MultiDigestInputStream body, Map<String, String> metadata) {
    ObjectChecksum checksum = fromBody(body);
    if (checksum != null) {
      metadata.put(METADATA_KEY, checksum.algorithm + ":" + checksum.value + ":" + metadata.get(ETAG));
    }
  }

  static void addHeaders(ResponseBuilder response, ObjectChecksum checksum) {
    if (checksum != null) {
      response.header(checksum.algorithm.getHeaderName(), checksum.value);
      response.header(CHECKSUM_TYPE_HEADER, FULL_OBJECT);
    }
  }

  @XmlElement(name = "ChecksumCRC32")
  public String getCrc32() {
    return valueOf(TrailerHeader.CRC32);
  }

  @XmlElement(name = "ChecksumCRC32C")
  public String getCrc32c() {
    return valueOf(TrailerHeader.CRC32C);
  }

  @XmlElement(name = "ChecksumCRC64NVME")
  public String getCrc64Nvme() {
    return valueOf(TrailerHeader.CRC64NVME);
  }

  @XmlElement(name = "ChecksumSHA1")
  public String getSha1() {
    return valueOf(TrailerHeader.SHA1);
  }

  @XmlElement(name = "ChecksumSHA256")
  public String getSha256() {
    return valueOf(TrailerHeader.SHA256);
  }

  @XmlElement(name = "ChecksumType")
  public String getType() {
    return FULL_OBJECT;
  }

  private String valueOf(TrailerHeader requested) {
    return algorithm == requested ? value : null;
  }
}
