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

import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INTERNAL_ERROR;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_XML;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;
import static org.apache.hadoop.ozone.s3.util.S3Consts.S3_XML_NAMESPACE;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import javax.xml.parsers.FactoryConfigurationError;
import javax.xml.parsers.ParserConfigurationException;
import javax.xml.parsers.SAXParserFactory;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.util.XMLUtils;
import org.xml.sax.Attributes;
import org.xml.sax.InputSource;
import org.xml.sax.SAXException;
import org.xml.sax.SAXParseException;
import org.xml.sax.XMLReader;
import org.xml.sax.helpers.DefaultHandler;

/**
 * Parser for the CreateBucketConfiguration XML request body.
 * Only {@code Bucket/Type} is interpreted; other valid S3 elements are ignored.
 */
final class CreateBucketConfiguration {

  private static final String ROOT_ELEMENT = "CreateBucketConfiguration";
  private static final String BUCKET_ELEMENT = "Bucket";
  private static final String TYPE_ELEMENT = "Type";
  private static final String DIRECTORY_BUCKET_TYPE = "Directory";

  private static final Object FACTORY_LOCK = new Object();
  private static volatile SAXParserFactory saxParserFactory;

  private CreateBucketConfiguration() {
  }

  /**
   * Parses a non-empty CreateBucketConfiguration XML body and returns whether it requests a directory bucket.
   *
   * @throws OS3Exception with {@link org.apache.hadoop.ozone.s3.exception.S3ErrorTable#MALFORMED_XML} if the XML
   *     is malformed, uses an unexpected root or namespace, contains duplicate {@code Bucket} or {@code Type}
   *     elements, nests elements inside {@code Type}, or specifies a bucket type other than {@code Directory}
   */
  static boolean isDirectoryBucket(byte[] body, String bucketName) throws OS3Exception {
    XMLReader xmlReader = newXmlReader(bucketName);
    Handler handler = new Handler();
    xmlReader.setContentHandler(handler);
    xmlReader.setErrorHandler(handler);
    try {
      xmlReader.parse(new InputSource(new ByteArrayInputStream(body)));
    } catch (SAXException | IOException ex) {
      throw newError(MALFORMED_XML, bucketName, ex);
    }
    return handler.isDirectoryBucket(bucketName);
  }

  private static XMLReader newXmlReader(String bucketName) throws OS3Exception {
    try {
      SAXParserFactory factory = saxParserFactory;
      if (factory == null) {
        synchronized (FACTORY_LOCK) {
          factory = saxParserFactory;
          if (factory == null) {
            SAXParserFactory created = XMLUtils.newSecureSAXParserFactory();
            created.setNamespaceAware(true);
            saxParserFactory = created;
            factory = created;
          }
        }
      }
      return factory.newSAXParser().getXMLReader();
    } catch (ParserConfigurationException | SAXException ex) {
      throw newError(INTERNAL_ERROR, bucketName, ex);
    } catch (FactoryConfigurationError ex) {
      throw newError(INTERNAL_ERROR, bucketName, new IllegalStateException(ex));
    }
  }

  private static final class Handler extends DefaultHandler {
    private int depth;
    private String rootNamespace = "";
    private int bucketCount;
    private boolean inBucket;
    private int typeCount;
    private boolean inType;
    // Short-lived per-request handler; accumulated text is bounded by BucketCrudHandler.MAX_CREATE_BUCKET_BODY_SIZE.
    @SuppressWarnings("PMD.AvoidStringBufferField")
    private final StringBuilder typeValue = new StringBuilder();
    private String bucketType;

    @Override
    public void startElement(String uri, String localName, String qName, Attributes attributes) throws SAXException {
      String namespace = uri == null ? "" : uri;
      if (depth == 0) {
        if (!ROOT_ELEMENT.equals(localName)
            || (!namespace.isEmpty() && !S3_XML_NAMESPACE.equals(namespace))) {
          throw new SAXException("Unexpected root element: " + qName);
        }
        rootNamespace = namespace;
      } else {
        if (!rootNamespace.equals(namespace)) {
          throw new SAXException("Unexpected namespace for element " + qName + ": " + namespace);
        }
        if (inType) {
          throw new SAXException("Unexpected child element inside " + TYPE_ELEMENT + ": " + qName);
        }
        if (depth == 1 && BUCKET_ELEMENT.equals(localName)) {
          bucketCount++;
          if (bucketCount > 1) {
            throw new SAXException("Duplicate " + BUCKET_ELEMENT + " element");
          }
          inBucket = true;
        } else if (depth == 2 && inBucket && TYPE_ELEMENT.equals(localName)) {
          typeCount++;
          if (typeCount > 1) {
            throw new SAXException("Duplicate " + TYPE_ELEMENT + " element");
          }
          inType = true;
          typeValue.setLength(0);
        }
      }
      depth++;
    }

    @Override
    public void characters(char[] ch, int start, int length) {
      if (inType) {
        typeValue.append(ch, start, length);
      }
    }

    @Override
    public void endElement(String uri, String localName, String qName) {
      depth--;
      if (depth == 2 && inType) {
        bucketType = typeValue.toString();
        inType = false;
      } else if (depth == 1 && inBucket) {
        inBucket = false;
      }
    }

    @Override
    public void error(SAXParseException ex) throws SAXException {
      throw ex;
    }

    private boolean isDirectoryBucket(String bucketName) throws OS3Exception {
      if (typeCount == 0) {
        return false;
      }
      if (!DIRECTORY_BUCKET_TYPE.equals(bucketType)) {
        throw newError(MALFORMED_XML, bucketName);
      }
      return true;
    }
  }
}
