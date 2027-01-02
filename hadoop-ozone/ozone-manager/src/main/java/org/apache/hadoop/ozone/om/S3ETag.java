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

package org.apache.hadoop.ozone.om;

import java.util.HexFormat;
import java.util.List;
import java.util.regex.Pattern;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.OzoneManagerVersion;
import org.apache.hadoop.ozone.om.helpers.OmKeyInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyLocationInfoGroup;
import org.apache.hadoop.ozone.om.helpers.OzoneFSUtils;
import org.apache.hadoop.ozone.om.upgrade.OMVersionManager;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.OMRequest;

/**
 * Computes the ETag that S3 clients see for a file that was stored without one, e.g. through ofs. It is made from the
 * ID of the first block: a replaced file gets new blocks, while a rename or a change of tags or ACLs keeps them.
 */
public final class S3ETag {

  /** MD5 of no content. */
  private static final String EMPTY_FILE_ETAG = "d41d8cd98f00b204e9800998ecf8427e";
  /** The dash tells clients and CopyObject in S3 Gateway that the ETag is not the MD5 of the content. */
  private static final String SUFFIX = "-oz";
  private static final Pattern COMPUTED_ETAG = Pattern.compile("[0-9a-f]{32}" + SUFFIX);

  private S3ETag() {
  }

  /** Adds the ETag to a key that an S3 request reads or lists. Other clients do not see it. */
  static OmKeyInfo addForRead(OmKeyInfo keyInfo, boolean isDirectory, OMVersionManager versionManager) {
    return OzoneManager.getS3Auth() != null && versionManager.isAllowed(OzoneManagerVersion.S3_COMPUTED_ETAG)
        ? add(keyInfo, isDirectory) : keyInfo;
  }

  /**
   * Adds the ETag to a key while an S3 write request is applied. The leader put the version into the request, so all
   * OMs and a later log replay decide the same way.
   */
  public static OmKeyInfo addForWrite(OmKeyInfo keyInfo, boolean isDirectory, OMRequest request) {
    return request.hasS3Authentication()
        && OzoneManagerVersion.S3_COMPUTED_ETAG.isSupportedBy((int) request.getLayoutVersion().getVersion())
        ? add(keyInfo, isDirectory) : keyInfo;
  }

  /** Whether a stored ETag is a computed one. Listings check this for every key, so the slow pattern comes last. */
  public static boolean isComputed(String eTag) {
    return eTag != null && eTag.endsWith(SUFFIX) && COMPUTED_ETAG.matcher(eTag).matches();
  }

  private static OmKeyInfo add(OmKeyInfo keyInfo, boolean isDirectory) {
    String storedETag = keyInfo.getMetadata().get(OzoneConsts.ETAG);
    // Old gateways store the computed ETag of the source with a copy.
    boolean hasOwnETag = storedETag != null && !isComputed(storedETag);
    // In OBS and LEGACY buckets the name of a file can end in a slash too.
    boolean isDirectoryMarker = keyInfo.getDataSize() == 0 && !OzoneFSUtils.isFile(keyInfo.getKeyName());
    // The content of a file that is open for hsync can still change.
    if (hasOwnETag || isDirectory || isDirectoryMarker || keyInfo.isHsync()) {
      return keyInfo;
    }
    OmKeyLocationInfoGroup latestVersion = keyInfo.getLatestVersionLocations();
    List<OmKeyLocationInfo> blocks = latestVersion == null ? List.of() : latestVersion.getBlocksLatestVersionOnly();
    final String eTag;
    if (keyInfo.getDataSize() == 0) {
      // An empty file can still have a block, if its writer died.
      eTag = EMPTY_FILE_ETAG;
    } else if (!blocks.isEmpty()) {
      HexFormat hex = HexFormat.of();
      eTag = hex.toHexDigits(blocks.get(0).getContainerID()) + hex.toHexDigits(blocks.get(0).getLocalID()) + SUFFIX;
    } else {
      return keyInfo;
    }
    return keyInfo.withMetadataMutations(metadata -> metadata.put(OzoneConsts.ETAG, eTag));
  }
}
