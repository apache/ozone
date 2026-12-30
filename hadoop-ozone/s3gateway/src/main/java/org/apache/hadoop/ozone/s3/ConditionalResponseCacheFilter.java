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

package org.apache.hadoop.ozone.s3;

import java.io.IOException;
import javax.servlet.http.HttpServletResponse;
import javax.ws.rs.container.ContainerRequestContext;
import javax.ws.rs.container.ContainerResponseContext;
import javax.ws.rs.container.ContainerResponseFilter;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response.Status;
import javax.ws.rs.ext.Provider;
import org.apache.hadoop.hdds.server.http.NoCacheFilter;

/**
 * Removes the default headers of {@link NoCacheFilter} from 304 and 412 responses, as AWS S3 does not send them.
 * On a 304 they would replace the freshness policy of the object in the client's cache. Headers set by the endpoint
 * are kept, because they are written to the servlet response after this filter.
 */
@Provider
public class ConditionalResponseCacheFilter implements ContainerResponseFilter {

  @Context
  private HttpServletResponse servletResponse;

  @Override
  public void filter(ContainerRequestContext request, ContainerResponseContext response) throws IOException {
    int status = response.getStatus();
    if (status == Status.NOT_MODIFIED.getStatusCode() || status == Status.PRECONDITION_FAILED.getStatusCode()) {
      servletResponse.setHeader(HttpHeaders.CACHE_CONTROL, null);
      servletResponse.setHeader(HttpHeaders.EXPIRES, null);
      servletResponse.setHeader("Pragma", null);
    }
  }
}
