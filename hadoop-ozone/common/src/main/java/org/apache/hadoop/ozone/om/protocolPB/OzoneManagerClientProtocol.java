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

package org.apache.hadoop.ozone.om.protocolPB;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.ozone.om.helpers.ErrorInfo;
import org.apache.hadoop.ozone.om.helpers.OmKeyEntry;
import org.apache.hadoop.ozone.om.helpers.OmMultipartUploadList;
import org.apache.hadoop.ozone.om.helpers.OmMultipartUploadListParts;
import org.apache.hadoop.ozone.om.helpers.ReadConsistency;
import org.apache.hadoop.ozone.om.protocol.OzoneManagerProtocol;
import org.apache.hadoop.ozone.om.protocol.S3Auth;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.ReadConsistencyHint;

/**
 * OzoneManagerClientProtocol defines interfaces needed on the client side
 * when communicating with Ozone Manager.
 */
public interface OzoneManagerClientProtocol extends OzoneManagerProtocol {
  /**
   * Returns failures by zero-based request index, including for repeated key names.
   * @param assumeS3Context if true, OM resolves the S3 volume and ignores the given volume name.
   */
  Map<Integer, ErrorInfo> deleteKeyEntries(String volumeName, String bucketName, List<OmKeyEntry> entries,
      boolean quiet, boolean assumeS3Context) throws IOException;

  /**
   * Lists the parts of a multipart upload.
   * @param assumeS3Context if true, OM resolves the S3 volume and ignores the given volume name.
   */
  OmMultipartUploadListParts listParts(String volumeName, String bucketName, String keyName, String uploadID,
      int partNumberMarker, int maxParts, boolean assumeS3Context) throws IOException;

  /**
   * Lists in-flight multipart uploads.
   * @param assumeS3Context if true, OM resolves the S3 volume and ignores the given volume name.
   */
  @SuppressWarnings("checkstyle:ParameterNumber")
  OmMultipartUploadList listMultipartUploads(String volumeName, String bucketName, String prefix, String keyMarker,
      String uploadIdMarker, int maxUploads, boolean withPagination, boolean assumeS3Context) throws IOException;

  /**
   * Sets the S3 Authentication information when OM request is generated as
   * part of the S3 API implementation from Ozone. S3 Gateway needs to add
   * authentication information on a per-request basis which is attached as
   * a thread local variable.
   */
  void setThreadLocalS3Auth(S3Auth s3Auth);

  void setThreadLocalReadConsistency(ReadConsistency readConsistency);

  void setThreadLocalReadConsistency(ReadConsistency readConsistency,
      Long localLeaseLogLimit, Long localLeaseTimeMs);

  S3Auth getThreadLocalS3Auth();

  ReadConsistency getThreadLocalReadConsistency();

  void clearThreadLocalS3Auth();

  void clearThreadLocalReadConsistency();

  ThreadLocal<S3Auth> getS3CredentialsProvider();

  /**
   * The thread-local read consistency hint sent with OM read requests, so it can be carried to threads that make
   * OM calls on behalf of the request.
   */
  ThreadLocal<ReadConsistencyHint> getReadConsistencyHintProvider();
}
