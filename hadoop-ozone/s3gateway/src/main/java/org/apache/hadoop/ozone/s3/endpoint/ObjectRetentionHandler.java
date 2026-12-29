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

import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.NOT_IMPLEMENTED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;

import java.io.IOException;
import javax.ws.rs.HttpMethod;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import org.apache.hadoop.ozone.audit.S3GAction;
import org.apache.hadoop.ozone.om.helpers.ObjectRetention;
import org.apache.hadoop.ozone.s3.endpoint.ObjectEndpoint.ObjectRequestContext;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.util.S3Consts;

/**
 * Handle requests for object retention.
 * <p>
 * Only {@code GetObjectRetention} is implemented; other HTTP methods of {@code ?retention} are rejected.
 */
class ObjectRetentionHandler extends ObjectOperationHandler {

  @Override
  Response handleGetRequest(ObjectRequestContext context, String keyName) throws IOException, OS3Exception {
    if (context.ignore(getAction())) {
      return null;
    }
    try {
      // Versioning is not implemented; ignoring versionId would return the retention of the current object.
      if (isUnsupportedVersionId(queryParams().get(S3Consts.QueryParams.VERSION_ID))) {
        throw newError(NOT_IMPLEMENTED, keyName);
      }
      ObjectRetention retention = getClientProtocol().getObjectRetention(null, context.getBucketName(), keyName);
      getMetrics().updateGetObjectRetentionSuccessStats(context.getStartNanos());
      return Response.ok(S3ObjectRetention.fromObjectRetention(retention), MediaType.APPLICATION_XML_TYPE).build();
    } catch (Exception e) {
      getMetrics().updateGetObjectRetentionFailureStats(context.getStartNanos());
      throw e;
    }
  }

  @Override
  S3GAction getAction() {
    if (queryParams().get(S3Consts.QueryParams.RETENTION) == null) {
      return null;
    }
    return HttpMethod.GET.equals(getContext().getMethod()) ? S3GAction.GET_OBJECT_RETENTION : S3GAction.NOT_IMPLEMENTED;
  }
}
