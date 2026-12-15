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

import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ARGUMENT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_XML;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PAYLOAD_TOO_LARGE;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;
import static org.apache.hadoop.ozone.s3.util.S3Consts.CHECKSUM_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.EXPECTED_BUCKET_OWNER_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.S3_XML_NAMESPACE;

import com.google.common.base.CharMatcher;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.CharBuffer;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashSet;
import java.util.Set;
import java.util.function.Supplier;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.xml.XMLConstants;
import javax.xml.bind.annotation.XmlAccessType;
import javax.xml.bind.annotation.XmlAccessorType;
import javax.xml.bind.annotation.XmlElement;
import javax.xml.bind.annotation.XmlRootElement;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.hadoop.ozone.audit.S3GAction;
import org.apache.hadoop.ozone.om.helpers.BucketRetention;
import org.apache.hadoop.ozone.om.helpers.RetentionDuration;
import org.apache.hadoop.ozone.om.helpers.RetentionUtil;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionMode;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.RetentionTimeUnit;
import org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;
import org.apache.hadoop.ozone.s3.util.S3Utils;
import org.apache.hadoop.util.Time;
import org.apache.ratis.util.MemoizedSupplier;
import org.xml.sax.Attributes;
import org.xml.sax.SAXException;

/**
 * Handles GET and PUT requests for the bucket Object Lock subresource.
 */
class BucketObjectLockHandler extends BucketOperationHandler {

  static final int MAX_BODY_BYTES = 64 * 1024;

  private static final Supplier<MessageUnmarshaller<ObjectLockConfiguration>> UNMARSHALLER =
      MemoizedSupplier.valueOf(() -> new MessageUnmarshaller<ObjectLockConfiguration>(ObjectLockConfiguration.class) {
        @Override
        protected XmlNamespaceFilter createNamespaceFilter() {
          return new ObjectLockNamespaceFilter();
        }
      });

  @Override
  Response handleGetRequest(S3RequestContext context, String bucketName) throws IOException {
    if (!queryParams().containsKey(QueryParams.OBJECT_LOCK)) {
      return null;
    }
    context.setAction(S3GAction.GET_BUCKET_OBJECT_LOCK_CONFIGURATION);

    Response response;
    try {
      verifyExpectedBucketOwner(context, bucketName, getHeaders());
      BucketRetention retention =
          getClientProtocol().getBucketObjectLockConfiguration(context.getVolumeName(), bucketName);
      response = Response.ok(ObjectLockConfiguration.fromBucketRetention(retention), MediaType.APPLICATION_XML_TYPE)
          .build();
    } catch (IOException | RuntimeException e) {
      getMetrics().updateGetBucketObjectLockConfigurationFailureStats(context.getStartNanos());
      throw e;
    }
    getMetrics().updateGetBucketObjectLockConfigurationSuccessStats(context.getStartNanos());
    return response;
  }

  @Override
  Response handlePutRequest(S3RequestContext context, String bucketName, InputStream body) throws IOException {
    if (!queryParams().containsKey(QueryParams.OBJECT_LOCK)) {
      return null;
    }
    context.setAction(S3GAction.PUT_BUCKET_OBJECT_LOCK_CONFIGURATION);

    HttpHeaders headers = getHeaders();
    ObjectLockConfiguration configuration;
    try {
      byte[] xml = body.readNBytes(MAX_BODY_BYTES + 1);
      if (xml.length > MAX_BODY_BYTES) {
        throw newError(PAYLOAD_TOO_LARGE, bucketName);
      }
      String contentMD5 = headers == null ? null : headers.getHeaderString(CHECKSUM_HEADER);
      if (contentMD5 != null) {
        S3Utils.validateContentMD5(contentMD5, DigestUtils.md5Hex(xml), bucketName);
      }
      configuration = UNMARSHALLER.get().readFrom(new ByteArrayInputStream(xml));
    } catch (IOException | WebApplicationException e) {
      throw newError(MALFORMED_XML, bucketName, e);
    }

    BucketRetention defaultRetention;
    try {
      defaultRetention = configuration.toBucketRetention();
      if (!defaultRetention.isEmpty()) {
        RetentionUtil.validateBucketRetention(defaultRetention, Time.now());
      }
    } catch (IllegalArgumentException e) {
      throw newError(INVALID_ARGUMENT, bucketName, e).withMessage(e.getMessage());
    }

    verifyExpectedBucketOwner(context, bucketName, headers);
    getClientProtocol().setBucketObjectLockConfiguration(context.getVolumeName(), bucketName, defaultRetention);
    return Response.ok().build();
  }

  private void verifyExpectedBucketOwner(S3RequestContext context, String bucketName, HttpHeaders headers)
      throws IOException {
    String expectedBucketOwner = headers == null ? null : headers.getHeaderString(EXPECTED_BUCKET_OWNER_HEADER);
    if (expectedBucketOwner != null && !expectedBucketOwner.isEmpty()) {
      S3Owner.verifyBucketOwnerCondition(headers, bucketName, context.getBucket(bucketName).getOwner());
    }
  }

  private static final class ObjectLockNamespaceFilter extends XmlNamespaceFilter {
    private static final ImmutableMap<String, ImmutableSet<String>> ALLOWED_CHILDREN = ImmutableMap.of(
        "", ImmutableSet.of("ObjectLockConfiguration"),
        "ObjectLockConfiguration", ImmutableSet.of("ObjectLockEnabled", "Rule"),
        "Rule", ImmutableSet.of("DefaultRetention"),
        "DefaultRetention", ImmutableSet.of("Mode", "Days", "Years", "DefaultEventHold"),
        "DefaultEventHold", ImmutableSet.of("Days", "Years"));
    private static final CharMatcher XML_WHITESPACE = CharMatcher.anyOf(" \t\r\n");

    private final Deque<Element> parents = new ArrayDeque<>();

    ObjectLockNamespaceFilter() {
      super(S3_XML_NAMESPACE);
      parents.push(new Element(""));
    }

    @Override
    public void startElement(String uri, String localName, String qName, Attributes attributes) throws SAXException {
      String name = localName == null || localName.isEmpty() ? qName : localName;
      Element parent = parents.peek();
      if (!ALLOWED_CHILDREN.getOrDefault(parent.name, ImmutableSet.of()).contains(name)) {
        throw new SAXException("Unexpected Object Lock element: " + name);
      }
      if (!parent.children.add(name)) {
        throw new SAXException("Duplicate Object Lock element: " + name);
      }
      for (int i = 0; i < attributes.getLength(); i++) {
        String attribute = attributes.getQName(i);
        if (!XMLConstants.XMLNS_ATTRIBUTE.equals(attribute)
            && !attribute.startsWith(XMLConstants.XMLNS_ATTRIBUTE + ":")) {
          throw new SAXException("Unexpected Object Lock attribute: " + attribute);
        }
      }

      parents.push(new Element(name));
      super.startElement(uri, localName, qName, attributes);
    }

    @Override
    public void endElement(String uri, String localName, String qName) throws SAXException {
      super.endElement(uri, localName, qName);
      parents.pop();
    }

    @Override
    public void characters(char[] text, int start, int length) throws SAXException {
      String name = parents.peek().name;
      if (ALLOWED_CHILDREN.containsKey(name) && !XML_WHITESPACE.matchesAllOf(CharBuffer.wrap(text, start, length))) {
        throw new SAXException("Unexpected text in Object Lock element: " + name);
      }
      super.characters(text, start, length);
    }

    private static final class Element {
      private final String name;
      private final Set<String> children = new HashSet<>();

      Element(String name) {
        this.name = name;
      }
    }
  }

  @XmlRootElement(name = "ObjectLockConfiguration")
  @XmlAccessorType(XmlAccessType.FIELD)
  private static final class ObjectLockConfiguration {
    @XmlElement(name = "ObjectLockEnabled")
    private String enabled;
    @XmlElement(name = "Rule")
    private Rule rule;

    static ObjectLockConfiguration fromBucketRetention(BucketRetention retention) {
      ObjectLockConfiguration configuration = new ObjectLockConfiguration();
      configuration.enabled = "Enabled";
      if (!retention.isEmpty()) {
        DefaultRetention defaultRetention = new DefaultRetention();
        defaultRetention.mode = retention.getRetentionMode().name();
        defaultRetention.setDuration(retention.getDuration());
        if (retention.getDefaultEventHold() != null) {
          defaultRetention.eventHold = new Duration();
          defaultRetention.eventHold.setDuration(retention.getDefaultEventHold());
        }
        configuration.rule = new Rule();
        configuration.rule.defaultRetention = defaultRetention;
      }
      return configuration;
    }

    BucketRetention toBucketRetention() {
      if (!"Enabled".equals(enabled)) {
        throw new IllegalArgumentException("ObjectLockEnabled must be Enabled");
      }
      if (rule == null) {
        return BucketRetention.empty();
      }
      DefaultRetention retention = rule.defaultRetention;
      if (retention == null || retention.mode == null) {
        throw new IllegalArgumentException("Rule requires DefaultRetention with a Mode");
      }

      RetentionDuration fixed = retention.toDuration();
      RetentionDuration eventHold = retention.eventHold == null ? null : retention.eventHold.toDuration();
      if (retention.eventHold != null && eventHold == null) {
        throw new IllegalArgumentException("DefaultEventHold requires Days or Years");
      }

      RetentionMode mode;
      try {
        mode = RetentionMode.valueOf(retention.mode);
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException("Mode must be GOVERNANCE or COMPLIANCE", e);
      }
      return new BucketRetention(mode, fixed, eventHold);
    }
  }

  @XmlAccessorType(XmlAccessType.FIELD)
  private static final class Rule {
    @XmlElement(name = "DefaultRetention")
    private DefaultRetention defaultRetention;
  }

  @XmlAccessorType(XmlAccessType.FIELD)
  private static final class DefaultRetention extends Duration {
    @XmlElement(name = "Mode")
    private String mode;
    @XmlElement(name = "DefaultEventHold")
    private Duration eventHold;
  }

  @XmlAccessorType(XmlAccessType.FIELD)
  private static class Duration {
    @XmlElement(name = "Days")
    private String days;
    @XmlElement(name = "Years")
    private String years;

    void setDuration(RetentionDuration duration) {
      if (duration != null) {
        String value = Long.toString(duration.getDuration());
        if (duration.getTimeUnit() == RetentionTimeUnit.DAYS) {
          days = value;
        } else {
          years = value;
        }
      }
    }

    RetentionDuration toDuration() {
      if (days == null && years == null) {
        return null;
      }
      if (days != null && years != null) {
        throw new IllegalArgumentException("Specify either Days or Years");
      }

      RetentionTimeUnit unit = days == null ? RetentionTimeUnit.YEARS : RetentionTimeUnit.DAYS;
      String value = days == null ? years : days;
      try {
        return new RetentionDuration(unit, Long.parseLong(value.trim()));
      } catch (NumberFormatException e) {
        throw new IllegalArgumentException("Days or Years must be an integer", e);
      }
    }
  }
}
