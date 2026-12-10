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

import com.google.common.base.CharMatcher;
import java.nio.CharBuffer;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import javax.xml.XMLConstants;
import org.xml.sax.Attributes;
import org.xml.sax.SAXException;

/** Rejects unexpected XML structure before binding the object retention fields. */
final class RetentionXmlFilter extends XmlNamespaceFilter {
  private static final Map<String, Set<String>> CHILDREN = Map.of(
      "", Set.of("Retention"),
      "Retention", Set.of("Mode", "RetainUntilDate", "EventHold", "EventHoldDuration"),
      "EventHoldDuration", Set.of("Days", "Years"));
  private static final CharMatcher XML_WHITESPACE = CharMatcher.anyOf(" \t\r\n");
  private final Deque<Element> parents = new ArrayDeque<>();

  RetentionXmlFilter() {
    super(S3_XML_NAMESPACE);
    parents.push(new Element("", new HashSet<>()));
  }

  @Override
  public void startElement(String uri, String localName, String qName, Attributes attributes) throws SAXException {
    String name = localName == null || localName.isEmpty() ? qName : localName;
    Element parent = parents.peek();
    String namespace = uri.isEmpty() ? attributes.getValue(XMLConstants.XMLNS_ATTRIBUTE) : uri;
    if (!CHILDREN.getOrDefault(parent.name(), Set.of()).contains(name)
        || (namespace != null && !namespace.isEmpty() && !S3_XML_NAMESPACE.equals(namespace))) {
      throw new SAXException("Unexpected retention element: " + name);
    }
    if (!parent.children().add(name)) {
      throw new SAXException("Duplicate retention element: " + name);
    }
    for (int i = 0; i < attributes.getLength(); i++) {
      String attribute = attributes.getQName(i);
      if (!XMLConstants.XMLNS_ATTRIBUTE.equals(attribute)
          && !attribute.startsWith(XMLConstants.XMLNS_ATTRIBUTE + ":")) {
        throw new SAXException("Unexpected retention attribute: " + attribute);
      }
    }
    parents.push(new Element(name, new HashSet<>()));
    super.startElement(uri, localName, qName, attributes);
  }

  @Override
  public void endElement(String uri, String localName, String qName) throws SAXException {
    super.endElement(uri, localName, qName);
    parents.pop();
  }

  @Override
  public void characters(char[] text, int start, int length) throws SAXException {
    String name = parents.peek().name();
    if (CHILDREN.containsKey(name) && !XML_WHITESPACE.matchesAllOf(CharBuffer.wrap(text, start, length))) {
      throw new SAXException("Unexpected text in retention element: " + name);
    }
    super.characters(text, start, length);
  }

  private record Element(String name, Set<String> children) {
  }
}
