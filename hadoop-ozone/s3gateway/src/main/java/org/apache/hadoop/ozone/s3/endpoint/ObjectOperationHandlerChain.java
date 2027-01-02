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

import java.io.IOException;
import java.io.InputStream;
import java.util.LinkedList;
import java.util.List;
import java.util.Objects;
import javax.ws.rs.core.Response;
import org.apache.hadoop.ozone.audit.S3GAction;
import org.apache.hadoop.ozone.s3.endpoint.ObjectEndpoint.ObjectRequestContext;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;

/** Chain of responsibility for {@link ObjectOperationHandler}s. */
final class ObjectOperationHandlerChain extends ObjectOperationHandler {

  private final List<ObjectOperationHandler> handlers;

  private ObjectOperationHandlerChain(List<ObjectOperationHandler> handlers) {
    this.handlers = handlers;
  }

  @Override
  S3GAction getAction() {
    return handlers.stream().map(ObjectOperationHandler::getAction)
        .filter(Objects::nonNull).findFirst().orElse(null);
  }

  @Override
  Response handleDeleteRequest(ObjectRequestContext context, String keyName) throws IOException, OS3Exception {
    for (ObjectOperationHandler handler : handlers) {
      Response response = handler.handleDeleteRequest(context, keyName);
      if (response != null) {
        return response;
      }
    }
    return null;
  }

  @Override
  Response handleGetRequest(ObjectRequestContext context, String keyName) throws IOException, OS3Exception {
    for (ObjectOperationHandler handler : handlers) {
      Response response = handler.handleGetRequest(context, keyName);
      if (response != null) {
        return response;
      }
    }
    return null;
  }

  @Override
  Response handleHeadRequest(ObjectRequestContext context, String keyName) throws IOException, OS3Exception {
    for (ObjectOperationHandler handler : handlers) {
      Response response = handler.handleHeadRequest(context, keyName);
      if (response != null) {
        return response;
      }
    }
    return null;
  }

  @Override
  Response handlePutRequest(ObjectRequestContext context, String keyName, InputStream body)
      throws IOException, OS3Exception {
    for (ObjectOperationHandler handler : handlers) {
      Response response = handler.handlePutRequest(context, keyName, body);
      if (response != null) {
        return response;
      }
    }
    return null;
  }

  static Builder newBuilder(ObjectEndpoint endpoint) {
    return new Builder(endpoint);
  }

  /** Builds {@code ObjectOperationHandlerChain}. */
  static final class Builder {
    private final List<ObjectOperationHandler> handlers = new LinkedList<>();
    private final ObjectEndpoint endpoint;

    private Builder(ObjectEndpoint endpoint) {
      this.endpoint = endpoint;
    }

    /** Append {@code handler} to the list of delegates. */
    Builder add(ObjectOperationHandler handler) {
      handlers.add(handler.copyDependenciesFrom(endpoint));
      return this;
    }

    /** Create {@code ObjectOperationHandlerChain} with the list of delegates. */
    ObjectOperationHandler build() {
      return new ObjectOperationHandlerChain(handlers)
          .copyDependenciesFrom(endpoint);
    }
  }
}
