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

import static org.apache.hadoop.ozone.s3.util.S3Consts.S3_XML_NAMESPACE;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashSet;
import java.util.Set;
import org.xml.sax.Attributes;
import org.xml.sax.SAXException;

/**
 * Custom unmarshaller to read the legal hold of an object.
 */
public class LegalHoldUnmarshaller extends MessageUnmarshaller<S3LegalHold> {
  private static final ImmutableMap<String, ImmutableSet<String>> ALLOWED_CHILDREN = ImmutableMap.of(
      "", ImmutableSet.of("LegalHold"),
      "LegalHold", ImmutableSet.of("Status"));

  public LegalHoldUnmarshaller() {
    super(S3LegalHold.class);
  }

  @Override
  protected XmlNamespaceFilter createNamespaceFilter() {
    return new LegalHoldNamespaceFilter();
  }

  private static class LegalHoldNamespaceFilter extends XmlNamespaceFilter {
    private final Deque<String> parents = new ArrayDeque<>();
    // Each element has only one allowed parent, so a name seen twice is a repeated element.
    private final Set<String> seen = new HashSet<>();

    LegalHoldNamespaceFilter() {
      super(S3_XML_NAMESPACE);
    }

    @Override
    public void startElement(String uri, String localName, String qName, Attributes attributes) throws SAXException {
      // Match JAXB's name selection when the SAX parser is not namespace-aware.
      String name = localName == null || localName.isEmpty() ? qName : localName;
      String parent = parents.isEmpty() ? "" : parents.peek();
      if (!ALLOWED_CHILDREN.getOrDefault(parent, ImmutableSet.of()).contains(name)) {
        throw new SAXException("Unsupported or invalid legal hold element: " + name);
      }
      if (!seen.add(name)) {
        throw new SAXException("Duplicate legal hold element: " + name);
      }
      parents.push(name);
      super.startElement(uri, localName, qName, attributes);
    }

    @Override
    public void endElement(String uri, String localName, String qName) throws SAXException {
      super.endElement(uri, localName, qName);
      parents.pop();
    }
  }
}
