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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import javax.ws.rs.WebApplicationException;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Tests XML parsing for {@link LegalHoldUnmarshaller}.
 */
public class TestLegalHoldUnmarshaller {

  @Test
  public void fromStreamWithNamespace() {
    S3LegalHold legalHold = unmarshall(
        "<LegalHold xmlns=\"" + S3Consts.S3_XML_NAMESPACE + "\"><Status>ON</Status></LegalHold>");

    assertTrue(legalHold.toLegalHold());
  }

  @ParameterizedTest
  @CsvSource({
      "<LegalHold><Status>ON</Status><Foo/></LegalHold>, Foo",
      "<LegalHold><Status>ON<Foo/></Status></LegalHold>, Foo",
      "<Status>ON</Status>, Status"
  })
  public void rejectUnsupportedElements(String xml, String element) {
    WebApplicationException ex = assertThrows(WebApplicationException.class, () -> unmarshall(xml));

    assertEquals("Unsupported or invalid legal hold element: " + element, ex.getMessage());
  }

  @Test
  public void rejectDuplicateStatus() {
    WebApplicationException ex = assertThrows(WebApplicationException.class,
        () -> unmarshall("<LegalHold><Status>ON</Status><Status>OFF</Status></LegalHold>"));

    assertEquals("Duplicate legal hold element: Status", ex.getMessage());
  }

  private static S3LegalHold unmarshall(String xml) {
    return new LegalHoldUnmarshaller().readFrom(new ByteArrayInputStream(xml.getBytes(UTF_8)));
  }
}
