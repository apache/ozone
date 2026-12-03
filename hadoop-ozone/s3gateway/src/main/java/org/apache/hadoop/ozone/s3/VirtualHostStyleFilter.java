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

import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_DOMAIN_NAME;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_REQUEST;
import static org.apache.hadoop.ozone.s3.util.S3Utils.wrapOS3Exception;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.net.HostAndPort;
import com.google.common.net.InetAddresses;
import java.io.IOException;
import java.net.URI;
import java.util.Arrays;
import javax.annotation.Priority;
import javax.inject.Inject;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.container.ContainerRequestContext;
import javax.ws.rs.container.ContainerRequestFilter;
import javax.ws.rs.container.PreMatching;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MultivaluedMap;
import javax.ws.rs.core.UriBuilder;
import javax.ws.rs.ext.Provider;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Filter used to convert virtual host style pattern to path style pattern.
 */

@Provider
@PreMatching
@Priority(VirtualHostStyleFilter.PRIORITY)
public class VirtualHostStyleFilter implements ContainerRequestFilter {

  public static final int PRIORITY = AuthorizationFilter.PRIORITY +
      S3GatewayHttpServer.FILTER_PRIORITY_DO_AFTER;

  private static final Logger LOG = LoggerFactory.getLogger(
      VirtualHostStyleFilter.class);

  @Inject
  private OzoneConfiguration conf;

  private String[] domains;

  @Override
  public void filter(ContainerRequestContext requestContext) throws
      IOException {
    if (domains == null) {
      loadDomains();
    }

    if (domains.length == 0) {
      // domains is not configured, might be it is path style.
      // So, do not continue further, just return.
      return;
    }
    //Get the value of the host
    String host = requestContext.getHeaderString(HttpHeaders.HOST);
    host = checkHostWithoutPort(host);
    String domain = getDomainName(host);

    if (domain == null) {
      // The domain list and request URI go to the log only, not to the unauthenticated client.
      LOG.debug("Invalid S3 Gateway request {}: no matching domain {} for the host {}",
          requestContext.getUriInfo().getRequestUri(), Arrays.toString(domains), host);
      throw getException("No matching domain for the host {" + host + "}");
    }

    LOG.debug("Http header host name is {}", host);
    LOG.debug("Domain name matched is {}", domain);

    //Check if we have a Virtual Host style request, host length greater than
    // address length means it is virtual host style, we need to convert to
    // path style.
    if (host.length() > domain.length()) {
      String bucketName = host.substring(0, host.length() - domain.length());

      if (!bucketName.endsWith(".")) {
        //Checking this as the virtual host style pattern is http://bucket.host/
        throw getException("Host {" + host + "} is in invalid format");
      } else {
        bucketName = bucketName.substring(0, bucketName.length() - 1);
      }
      LOG.debug("Bucket name is {}", bucketName);

      URI baseURI = requestContext.getUriInfo().getBaseUri();
      String currentPath = requestContext.getUriInfo().getPath();
      String newPath = bucketName;
      MultivaluedMap<String, String> queryParams = requestContext.getUriInfo()
          .getQueryParameters();
      UriBuilder requestAddrBuilder = UriBuilder.fromUri(baseURI).path(newPath);
      if (currentPath != null) {
        requestAddrBuilder.path(currentPath);
      }
      queryParams.forEach((k, v) -> requestAddrBuilder.queryParam(k,
          v.toArray()));
      URI requestAddr = requestAddrBuilder.build();
      requestContext.setRequestUri(baseURI, requestAddr);
    }
  }

  private WebApplicationException getException(String message) {
    // A 400 S3 error, not a 500, so that S3 clients fail fast instead of retrying.
    return wrapOS3Exception(S3ErrorTable.newError(INVALID_REQUEST).withMessage(message));
  }

  @VisibleForTesting
  public void setConfiguration(OzoneConfiguration config) {
    this.conf = config;
    loadDomains();
  }

  private void loadDomains() {
    String[] loaded = conf.getTrimmedStrings(OZONE_S3G_DOMAIN_NAME);
    for (int i = 0; i < loaded.length; i++) {
      loaded[i] = normalizeDomain(loaded[i]);
    }
    domains = loaded;
  }

  /**
   * This method finds the longest match with the domain name, except for a host
   * that still holds a colon once its port is stripped, which has to be one of
   * the configured domains itself, compared as an address rather than as text.
   * @param host
   * @return domain name matched with the host. if none of them are matching,
   * return null.
   */
  private String getDomainName(String host) {
    // A colon at this point means an IPv6 literal (or a Host header malformed
    // enough that checkHostWithoutPort returned it as it came), and neither can
    // carry a bucket prefix. Matched by suffix, 2001:db8::1 would match the
    // domain ::1 and be read as a request for a bucket named "2001:db8".
    if (host.indexOf(':') >= 0) {
      for (String domainVal : domains) {
        if (isSameAddress(host, domainVal)) {
          // The host itself, so that the caller sees nothing left in front of
          // the domain to read as a bucket, however the two spell the address.
          return host;
        }
      }
      return null;
    }

    String match = null;
    int length = 0;
    for (String domainVal : domains) {
      if (host.endsWith(domainVal)) {
        int len = domainVal.length();
        if (len > length) {
          length = len;
          match = domainVal;
        }
      }
    }
    return match;
  }

  /**
   * Strips a trailing port from the Host header, if present. Uses bracket-aware
   * parsing so IPv6 literals are handled correctly: {@code [::1]:9878} and
   * {@code [::1]} both yield {@code ::1}, and a bare {@code 2001:db8::1} (whose
   * colons are part of the address, not a port) is returned unchanged. A plain
   * {@code lastIndexOf(':')} would mistake an address segment for the port.
   */
  @VisibleForTesting
  String checkHostWithoutPort(String host) {
    try {
      return HostAndPort.fromString(host).getHost();
    } catch (IllegalArgumentException e) {
      // Malformed Host header (e.g. unbalanced brackets): fall back to the raw
      // value so it is rejected with a clear "no matching domain" error rather
      // than failing with an internal error.
      return host;
    }
  }

  /**
   * Compares a host with a configured domain by address rather than by
   * spelling, so that a client writing the gateway's address in a form other
   * than the configured one still reaches it: ::1 and 0:0:0:0:0:0:0:1 are the
   * same address, and hexadecimal digits may be in either case. A zone names an
   * interface of the node holding the address and must not be sent on the wire
   * (RFC 9844), so one the operator wrote in the domain is dropped before
   * comparing, while a Host header carrying one names no gateway. Neither is
   * ever resolved: Guava accepts a scoped literal as a valid address but throws
   * on parsing one whose interface this node does not have.
   */
  private static boolean isSameAddress(String host, String domain) {
    if (host.indexOf('%') >= 0) {
      return false;
    }
    String domainAddress = stripZone(domain);
    return host.equals(domainAddress)
        || (InetAddresses.isInetAddress(host) && InetAddresses.isInetAddress(domainAddress)
            && InetAddresses.forString(host).equals(InetAddresses.forString(domainAddress)));
  }

  private static String stripZone(String host) {
    int mark = host.indexOf('%');
    return mark < 0 ? host : host.substring(0, mark);
  }

  /**
   * Strips surrounding brackets from a configured IPv6 domain so it matches the
   * unbracketed host produced by {@link #checkHostWithoutPort(String)}, letting
   * {@code ozone.s3g.domain.name} be configured in either form. For example
   * {@code [::1]} becomes {@code ::1}; other values are returned unchanged.
   */
  private static String normalizeDomain(String domain) {
    if (domain.length() > 1 && domain.startsWith("[") && domain.endsWith("]")) {
      return domain.substring(1, domain.length() - 1);
    }
    return domain;
  }
}
