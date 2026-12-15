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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.nio.CharBuffer;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashSet;
import java.util.Set;
import javax.xml.XMLConstants;
import org.xml.sax.Attributes;
import org.xml.sax.SAXException;

/**
 * Validates the XML structure of a bucket Object Lock configuration.
 */
final class ObjectLockNamespaceFilter extends XmlNamespaceFilter {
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
