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

package org.apache.hadoop.ozone.recon.chatbot.recon;

import static org.apache.hadoop.ozone.recon.OMMetadataManagerTestUtils.getRandomPipeline;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.ws.rs.core.Response;
import org.apache.hadoop.hdds.protocol.DatanodeDetails;
import org.apache.hadoop.ozone.recon.api.types.ContainerDiscrepancyInfo;
import org.apache.hadoop.ozone.recon.api.types.ExportJob;
import org.apache.hadoop.ozone.recon.api.types.KeyMetadata;
import org.apache.hadoop.ozone.recon.api.types.KeysResponse;
import org.junit.jupiter.api.Test;

/** Tests for {@link ReconResponseUnwrapper}. */
public class TestReconResponseUnwrapper {

  @Test
  public void testUnwrapSuccess() throws IOException {
    Response response = Response.ok(Collections.singletonMap("key", "value")).build();
    JsonNode node = ReconResponseUnwrapper.unwrap(response);
    assertTrue(node.isObject());
    assertEquals("value", node.get("key").asText());
  }

  @Test
  public void testUnwrapNullEntity() throws IOException {
    Response response = Response.ok().build();
    JsonNode node = ReconResponseUnwrapper.unwrap(response);
    assertTrue(node.isObject());
    assertTrue(node.isEmpty());
  }

  @Test
  public void testUnwrapEntityWithHddsPipeline() throws IOException {
    ContainerDiscrepancyInfo info = new ContainerDiscrepancyInfo();
    info.setContainerID(1L);
    info.setPipelines(Collections.singletonList(getRandomPipeline()));
    info.setExistsAt("SCM");
    Response response = Response.ok(
        Collections.singletonMap("containerDiscrepancyInfo", Collections.singletonList(info))).build();

    JsonNode pipeline = ReconResponseUnwrapper.unwrap(response)
        .get("containerDiscrepancyInfo").get(0).get("pipelines").get(0);
    assertTrue(pipeline.isObject());
    assertTrue(pipeline.get("creationTimestamp").isTextual());
  }

  @Test
  public void testUnwrapExportJobListsExpectedJsonFields() throws IOException {
    ExportJob job = new ExportJob("job-export-1", "MISSING", 3);
    job.setStatus(ExportJob.JobStatus.QUEUED);
    job.setFilePath("/tmp/recon/export/secret.csv");
    Response response = Response.ok(Collections.singletonList(job)).build();

    JsonNode fields = ReconResponseUnwrapper.unwrap(response).get(0);
    List<String> serialized = new ArrayList<>();
    Iterator<String> names = fields.fieldNames();
    names.forEachRemaining(serialized::add);
    Collections.sort(serialized);
    assertEquals(List.of(
        "completedAt", "downloadAllowed", "downloadCount", "downloadsRemaining", "estimatedTotal",
        "fileName", "filePath", "jobId", "maxDownloads", "progressPercent", "queuePosition", "startedAt",
        "state", "status", "submittedAt", "totalRecords"),
        serialized);
  }

  @Test
  public void testContainerKeysResponseHasExpectedFields() throws IOException {
    KeyMetadata key = new KeyMetadata();
    key.setVolume("vol");
    key.setBucket("bucket");
    key.setKey("k1");
    key.setCompletePath("/vol/bucket/k1");
    key.setDataSize(10);
    key.setCreationTime(Instant.EPOCH);
    key.setModificationTime(Instant.EPOCH);
    key.getVersions().add(0L);
    key.getBlockIds().put(0L, Collections.singletonList(new KeyMetadata.ContainerBlockMetadata(5L, 7L)));

    JsonNode body = ReconResponseUnwrapper.unwrap(
        Response.ok(new KeysResponse(1, Collections.singletonList(key), "/vol/bucket/k1")).build());

    assertEquals(1, body.get("totalCount").asLong());
    assertEquals("/vol/bucket/k1", body.get("lastKey").asText());
    JsonNode first = body.get("keys").get(0);
    for (String field : new String[] {"volume", "bucket", "key", "completePath", "dataSize", "versions"}) {
      assertTrue(first.has(field), field);
    }
    assertTrue(first.get("creationTime").isTextual());
    assertEquals(5L, first.get("blockIds").get("0").get(0).get("containerID").asLong());
  }

  @Test
  public void testUnwrapDecommissionDatanodeDetailsFieldNames() throws IOException {
    DatanodeDetails datanode = DatanodeDetails.newBuilder()
        .setHostName("dn1")
        .setIpAddress("10.0.0.1")
        .setUuid(UUID.fromString("654c4b89-04ef-4015-8a3b-50d0fb0e1684"))
        .build();
    Map<String, Object> entry = new HashMap<>();
    entry.put("datanodeDetails", datanode);
    Map<String, Object> responseMap = new HashMap<>();
    responseMap.put("DatanodesDecommissionInfo", Collections.singletonList(entry));

    JsonNode details = ReconResponseUnwrapper.unwrap(Response.ok(responseMap).build())
        .get("DatanodesDecommissionInfo").get(0).get("datanodeDetails");
    for (String field : new String[] {"uuidString", "hostName", "ipAddress"}) {
      assertTrue(details.has(field), field);
    }
    assertEquals("654c4b89-04ef-4015-8a3b-50d0fb0e1684", details.get("uuidString").asText());
    assertEquals("dn1", details.get("hostName").asText());
    assertEquals("10.0.0.1", details.get("ipAddress").asText());
  }

  @Test
  public void testUnwrapError() {
    Response response = Response.status(500).entity("Internal Error").build();
    IOException ex = assertThrows(IOException.class, () -> ReconResponseUnwrapper.unwrap(response));
    assertTrue(ex.getMessage().contains("500"));
    assertTrue(ex.getMessage().contains("Internal Error"));
  }
}
