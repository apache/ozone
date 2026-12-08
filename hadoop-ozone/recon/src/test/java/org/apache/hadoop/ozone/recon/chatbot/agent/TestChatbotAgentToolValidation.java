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

package org.apache.hadoop.ozone.recon.chatbot.agent;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.io.IOException;
import java.util.Collections;
import java.util.Map;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.recon.chatbot.ChatbotConfigKeys;
import org.apache.hadoop.ozone.recon.chatbot.llm.LLMClient;
import org.apache.hadoop.ozone.recon.chatbot.recon.ReconApiAllowlist;
import org.apache.hadoop.ozone.recon.chatbot.recon.ReconQueryExecutor;
import org.apache.hadoop.ozone.recon.chatbot.recon.ReconQueryResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/** Validation rules for container, pendingDeletion, and decommission tools. */
@ExtendWith(MockitoExtension.class)
public class TestChatbotAgentToolValidation {

  private static final String CONTAINER_KEYS = "api_v1_containers_keys";
  private static final String REPLICA_HISTORY = "api_v1_containers_replicaHistory";
  private static final String PENDING_DELETION = "api_v1_pendingDeletion";
  private static final String DECOMMISSION_DATANODE = "api_v1_datanodes_decommission_info_datanode";
  private static final String UNHEALTHY_STATE = "api_v1_containers_unhealthy_state";

  @Mock
  private LLMClient mockLlmClient;

  @Mock
  private ReconQueryExecutor mockReconQueryExecutor;

  @Mock
  private ReconApiAllowlist mockReconApiAllowlist;

  private ChatbotAgent agent;

  @BeforeEach
  public void setUp() throws IOException {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(ChatbotConfigKeys.OZONE_RECON_CHATBOT_ENABLED, true);
    conf.setBoolean(ChatbotConfigKeys.OZONE_RECON_CHATBOT_EXEC_REQUIRE_SAFE_SCOPE, true);
    conf.setInt(ChatbotConfigKeys.OZONE_RECON_CHATBOT_MAX_TOOL_CALLS, 5);

    lenient().when(mockReconQueryExecutor.execute(anyString(), anyMap()))
        .thenReturn(new ReconQueryResult(JsonNodeFactory.instance.objectNode(), 0, false, 1000));
    lenient().when(mockReconApiAllowlist.isRegistered(anyString())).thenReturn(true);

    // The real specs are used so the required and enum checks run as they do in production.
    agent = new ChatbotAgent(mockLlmClient, mockReconQueryExecutor, mockReconApiAllowlist,
        new LlmToolSpecFactory(), conf);
  }

  @Test
  public void testContainerKeysRejectsMissingContainerId() throws Exception {
    selectTool(CONTAINER_KEYS, "{}");
    String result = agent.processQuery("keys in container", null, null);
    assertNotNull(result);
    assertTrue(result.contains("containerId"));
    verify(mockReconQueryExecutor, never()).execute(anyString(), anyMap());
  }

  @Test
  public void testContainerKeysRejectsZeroContainerId() throws Exception {
    selectTool(CONTAINER_KEYS, "{\"containerId\":\"0\"}");
    String result = agent.processQuery("keys in container 0", null, null);
    assertNotNull(result);
    assertTrue(result.contains("containerId"));
    verify(mockReconQueryExecutor, never()).execute(anyString(), anyMap());
  }

  @Test
  public void testReplicaHistoryRejectsNegativeContainerId() throws Exception {
    selectTool(REPLICA_HISTORY, "{\"containerId\":\"-3\"}");
    String result = agent.processQuery("replica history", null, null);
    assertNotNull(result);
    assertTrue(result.contains("containerId"));
    verify(mockReconQueryExecutor, never()).execute(anyString(), anyMap());
  }

  @Test
  public void testPendingDeletionRejectsMissingComponent() throws Exception {
    selectTool(PENDING_DELETION, "{}");
    String result = agent.processQuery("pending deletion", null, null);
    assertNotNull(result);
    assertTrue(result.contains("component"));
    verify(mockReconQueryExecutor, never()).execute(anyString(), anyMap());
  }

  @Test
  public void testPendingDeletionRejectsDnComponent() throws Exception {
    selectTool(PENDING_DELETION, "{\"component\":\"dn\"}");
    String result = agent.processQuery("dn pending deletion", null, null);
    assertNotNull(result);
    assertTrue(result.contains("component=scm"));
    verify(mockReconQueryExecutor, never()).execute(anyString(), anyMap());
  }

  @Test
  public void testPendingDeletionRejectsOmComponent() throws Exception {
    selectTool(PENDING_DELETION, "{\"component\":\"om\"}");
    String result = agent.processQuery("om pending deletion", null, null);
    assertNotNull(result);
    assertTrue(result.contains("api_v1_keys_deletePending_summary"));
    verify(mockReconQueryExecutor, never()).execute(anyString(), anyMap());
  }

  @Test
  public void testPendingDeletionRejectsUnknownComponent() throws Exception {
    selectTool(PENDING_DELETION, "{\"component\":\"foo\"}");
    String result = agent.processQuery("pending", null, null);
    assertNotNull(result);
    assertTrue(result.contains("component=scm"));
    verify(mockReconQueryExecutor, never()).execute(anyString(), anyMap());
  }

  @Test
  public void testContainerIdWithSpacesIsTrimmedBeforeRouting() throws Exception {
    Map<String, String> params = executedParams(CONTAINER_KEYS, "{\"containerId\":\" 42 \"}");
    assertEquals("42", params.get("containerId"));
  }

  @Test
  public void testBlankUuidIsDroppedSoIpAddressIsUsed() throws Exception {
    Map<String, String> params =
        executedParams(DECOMMISSION_DATANODE, "{\"uuid\":\"   \",\"ipAddress\":\" 10.0.0.1 \"}");
    assertFalse(params.containsKey("uuid"));
    assertEquals("10.0.0.1", params.get("ipAddress"));
  }

  @Test
  public void testJsonNullUuidIsNotTurnedIntoTheTextNull() throws Exception {
    Map<String, String> params =
        executedParams(DECOMMISSION_DATANODE, "{\"uuid\":null,\"ipAddress\":\"10.0.0.1\"}");
    assertFalse(params.containsKey("uuid"));
  }

  @Test
  public void testUnhealthyStateIsRequired() throws Exception {
    selectTool(UNHEALTHY_STATE, "{\"limit\":5}");
    String result = agent.processQuery("unhealthy containers", null, null);
    assertNotNull(result);
    assertTrue(result.contains("'state'"));
    verify(mockReconQueryExecutor, never()).execute(anyString(), anyMap());
  }

  @Test
  public void testUnhealthyStateIsMatchedIgnoringCase() throws Exception {
    Map<String, String> params = executedParams(UNHEALTHY_STATE, "{\"state\":\"under_replicated\"}");
    assertEquals("UNDER_REPLICATED", params.get("state"));
  }

  @Test
  public void testUnhealthyStateOutsideEnumIsRejected() throws Exception {
    selectTool(UNHEALTHY_STATE, "{\"state\":\"broken\"}");
    String result = agent.processQuery("unhealthy containers", null, null);
    assertNotNull(result);
    assertTrue(result.contains("must be one of"));
    verify(mockReconQueryExecutor, never()).execute(anyString(), anyMap());
  }

  @Test
  public void testMismatchSideIsNormalized() throws Exception {
    Map<String, String> params = executedParams("api_v1_containers_mismatch", "{\"missingIn\":\"om\"}");
    assertEquals("OM", params.get("missingIn"));
  }

  @Test
  public void testPendingDeletionAllowsScmCaseInsensitive() throws Exception {
    selectTool(PENDING_DELETION, "{\"component\":\"SCM\"}");
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), isNull()))
        .thenReturn(new LLMClient.LLMResponse("ok", "m", 1, 1, null));
    agent.processQuery("scm pending", null, null);
    verify(mockReconQueryExecutor).execute(eq(PENDING_DELETION), anyMap());
  }

  @Test
  public void testDecommissionDatanodeRejectsBlankIdentifiers() throws Exception {
    selectTool(DECOMMISSION_DATANODE, "{}");
    String result = agent.processQuery("decommission node", null, null);
    assertNotNull(result);
    assertTrue(result.contains("uuid") || result.contains("ipAddress"));
    verify(mockReconQueryExecutor, never()).execute(anyString(), anyMap());
  }

  @Test
  public void testDecommissionDatanodeAllowsIpAddress() throws Exception {
    selectTool(DECOMMISSION_DATANODE, "{\"ipAddress\":\"10.0.0.1\"}");
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), isNull()))
        .thenReturn(new LLMClient.LLMResponse("ok", "m", 1, 1, null));
    agent.processQuery("decom 10.0.0.1", null, null);
    verify(mockReconQueryExecutor).execute(eq(DECOMMISSION_DATANODE), anyMap());
  }

  /** Runs a call that passes validation and returns the parameters the executor received. */
  @SuppressWarnings("unchecked")
  private Map<String, String> executedParams(String toolName, String argumentsJson) throws Exception {
    selectTool(toolName, argumentsJson);
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), isNull()))
        .thenReturn(new LLMClient.LLMResponse("ok", "m", 1, 1, null));
    agent.processQuery("question", null, null);
    ArgumentCaptor<Map<String, String>> captor = ArgumentCaptor.forClass(Map.class);
    verify(mockReconQueryExecutor).execute(eq(toolName), captor.capture());
    return captor.getValue();
  }

  private void selectTool(String toolName, String argumentsJson) throws LLMClient.LLMException {
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), anyList()))
        .thenReturn(new LLMClient.LLMResponse("", "test-model", 10, 20,
            Collections.singletonList(new LLMClient.ToolCallRequest(toolName, argumentsJson))));
  }
}
