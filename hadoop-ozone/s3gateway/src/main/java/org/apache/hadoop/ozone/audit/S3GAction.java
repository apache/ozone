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

package org.apache.hadoop.ozone.audit;

/**
 * Enum to define Audit Action types for S3Gateway.
 */
public enum S3GAction implements AuditAction {

  //BucketEndpoint
  GET_BUCKET,
  LIST_OBJECT_VERSIONS,
  CREATE_BUCKET,
  HEAD_BUCKET,
  DELETE_BUCKET,
  GET_ACL,
  PUT_ACL,
  LIST_MULTIPART_UPLOAD,
  MULTI_DELETE,
  GET_BUCKET_LOCATION,
  GET_BUCKET_LIFECYCLE,
  PUT_BUCKET_LIFECYCLE,
  DELETE_BUCKET_LIFECYCLE,

  //RootEndpoint
  LIST_S3_BUCKETS,
  LIST_DIRECTORY_BUCKETS,

  //ObjectEndpoint
  CREATE_MULTIPART_KEY,
  CREATE_MULTIPART_KEY_BY_COPY,
  COPY_OBJECT,
  CREATE_KEY,
  LIST_PARTS,
  GET_KEY,
  HEAD_KEY,
  INIT_MULTIPART_UPLOAD,
  COMPLETE_MULTIPART_UPLOAD,
  ABORT_MULTIPART_UPLOAD,
  DELETE_KEY,
  CREATE_DIRECTORY,
  GENERATE_SECRET,
  REVOKE_SECRET,
  GET_OBJECT_TORRENT,
  GET_OBJECT_TAGGING,
  PUT_OBJECT_TAGGING,
  DELETE_OBJECT_TAGGING,
  GET_OBJECT_RETENTION,
  PUT_OBJECT_RETENTION,
  PUT_OBJECT_LEGAL_HOLD,
  GET_OBJECT_LEGAL_HOLD,
  GET_BUCKET_TAGGING,
  PUT_BUCKET_TAGGING,
  PUT_BUCKET_OBJECT_LOCK_CONFIGURATION,
  GET_BUCKET_OBJECT_LOCK_CONFIGURATION,
  DELETE_BUCKET_TAGGING,
  GET_OBJECT_ACL,
  PUT_OBJECT_ACL,

  // STS endpoint
  ASSUME_ROLE,
  GET_CALLER_IDENTITY,

  GET_OBJECT_ATTRIBUTES,

  // bucket and object subresource operations that are not implemented
  NOT_IMPLEMENTED;
  
  @Override
  public String getAction() {
    return this.toString();
  }

}
