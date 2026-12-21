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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.ozone.recon.api.BucketEndpoint;
import org.apache.hadoop.ozone.recon.api.ClusterStateEndpoint;
import org.apache.hadoop.ozone.recon.api.ContainerEndpoint;
import org.apache.hadoop.ozone.recon.api.FeaturesEndpoint;
import org.apache.hadoop.ozone.recon.api.NSSummaryEndpoint;
import org.apache.hadoop.ozone.recon.api.NodeEndpoint;
import org.apache.hadoop.ozone.recon.api.OMDBInsightEndpoint;
import org.apache.hadoop.ozone.recon.api.PendingDeletionEndpoint;
import org.apache.hadoop.ozone.recon.api.PipelineEndpoint;
import org.apache.hadoop.ozone.recon.api.TaskStatusService;
import org.apache.hadoop.ozone.recon.api.TriggerDBSyncEndpoint;
import org.apache.hadoop.ozone.recon.api.UtilizationEndpoint;
import org.apache.hadoop.ozone.recon.api.VolumeEndpoint;
import org.apache.hadoop.ozone.recon.chatbot.agent.LlmToolSpecFactory;
import org.apache.hadoop.ozone.recon.chatbot.llm.LLMClient.ToolSpec;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Guards the chatbot's "single source of truth" invariant: a Recon tool must be declared in all
 * three places that reference it, or it cannot work safely. The three sources are:
 * <ul>
 *   <li>{@link LlmToolSpecFactory#getToolSpecs()} — what the LLM is told it may call,</li>
 *   <li>{@link ReconApiAllowlist} — what the agent permits before executing,</li>
 *   <li>{@link ReconEndpointRouter} — what actually dispatches to a Recon bean.</li>
 * </ul>
 *
 * <p>Adding, renaming, or removing a tool in only one or two of these places is a real,
 * easy-to-make bug (the catalog drifts silently). These tests fail fast when that happens.</p>
 */
public class TestReconToolCatalogConsistency {

  private static final int MAX_GUIDE_BYTES = 90_000;
  private static final Pattern TOOL_SECTION =
      Pattern.compile("^### `(api_v1_[^`]+)`\\s*$", Pattern.MULTILINE);
  private static final List<String> GUIDE_SECTION_HEADINGS = List.of(
      "**Summary.**",
      "**Purpose.**",
      "**Use when.**",
      "**Do not use when.**",
      "**Parameters.**",
      "**Returns.**",
      "**Errors and edge cases.**",
      "**Example.**"
  );

  private Set<String> toolSpecNames;
  private ReconApiAllowlist allowlist;
  private ReconEndpointRouter router;

  @BeforeEach
  public void setUp() {
    toolSpecNames = new LlmToolSpecFactory().getToolSpecs().stream()
        .map(ToolSpec::getName)
        .collect(Collectors.toSet());

    allowlist = new ReconApiAllowlist();

    // Mocked beans return null Responses — routability only depends on a matching switch case,
    // not on the bean's behavior.
    router = new ReconEndpointRouter(
        mock(ClusterStateEndpoint.class), mock(NodeEndpoint.class), mock(PipelineEndpoint.class),
        mock(ContainerEndpoint.class), mock(OMDBInsightEndpoint.class), mock(VolumeEndpoint.class),
        mock(BucketEndpoint.class), mock(TaskStatusService.class), mock(UtilizationEndpoint.class),
        mock(NSSummaryEndpoint.class), mock(TriggerDBSyncEndpoint.class), mock(PendingDeletionEndpoint.class),
        mock(FeaturesEndpoint.class), allowlist);
  }

  @Test
  public void testEveryToolSpecIsAllowlisted() {
    for (String name : toolSpecNames) {
      assertTrue(allowlist.isRegistered(name),
          "Tool '" + name + "' is advertised to the LLM but missing from ReconApiAllowlist");
    }
  }

  @Test
  public void testAllowlistAndToolSpecsAreExactlyInSync() {
    // Set equality catches drift in both directions: a spec without an allowlist entry, and an
    // orphaned allowlist entry with no corresponding tool spec.
    assertEquals(allowlist.getRegisteredTools(), toolSpecNames,
        "ReconApiAllowlist and LlmToolSpecFactory tool names have drifted out of sync");
  }

  @Test
  public void testEveryToolSpecIsRoutable() {
    for (String name : toolSpecNames) {
      // A registered tool must hit a switch case; the default case throws IllegalArgumentException.
      assertDoesNotThrow(() -> router.route(name, Collections.emptyMap()),
          "Tool '" + name + "' has no in-process route in ReconEndpointRouter");
    }
  }

  @Test
  public void testEveryToolDescriptionHasContractSections() {
    for (ToolSpec spec : new LlmToolSpecFactory().getToolSpecs()) {
      String description = spec.getDescription();
      assertTrue(description.contains("Use for:"), spec.getName());
      assertTrue(description.contains("Not for:"), spec.getName());
      assertTrue(description.contains("Returns:"), spec.getName());
      assertTrue(description.contains("Notes:"), spec.getName());
    }
  }

  @Test
  public void testEverySchemaParameterHasTypeAndDescription() {
    for (ToolSpec spec : new LlmToolSpecFactory().getToolSpecs()) {
      for (Map.Entry<String, Object> entry : spec.getParametersSchema().entrySet()) {
        @SuppressWarnings("unchecked")
        Map<String, Object> prop = (Map<String, Object>) entry.getValue();
        Object type = prop.get("type");
        Object description = prop.get("description");
        assertTrue(type instanceof String && !((String) type).isEmpty(), spec.getName() + "." + entry.getKey());
        assertTrue(description instanceof String && !((String) description).isEmpty(),
            spec.getName() + "." + entry.getKey());
      }
    }
  }

  @Test
  public void testRequiredParameterDescriptionsDoNotContainOptional() {
    LlmToolSpecFactory factory = new LlmToolSpecFactory();
    for (ToolSpec spec : factory.getToolSpecs()) {
      for (String required : spec.getRequired()) {
        @SuppressWarnings("unchecked")
        Map<String, Object> prop = (Map<String, Object>) spec.getParametersSchema().get(required);
        String description = (String) prop.get("description");
        assertFalse(description.toLowerCase().contains("optional"),
            spec.getName() + "." + required + " is required but description says Optional");
      }
    }
  }

  @Test
  public void testRequiredParameterNamesExistInSchema() {
    for (ToolSpec spec : new LlmToolSpecFactory().getToolSpecs()) {
      for (String required : spec.getRequired()) {
        assertTrue(spec.getParametersSchema().containsKey(required),
            spec.getName() + " requires missing parameter " + required);
      }
    }
  }

  @Test
  public void testNoToolOffersOffsetPaging() {
    for (ToolSpec spec : new LlmToolSpecFactory().getToolSpecs()) {
      for (String param : spec.getParametersSchema().keySet()) {
        assertFalse(param.equalsIgnoreCase("offset") || param.equalsIgnoreCase("page")
            || param.equalsIgnoreCase("pageNumber"), spec.getName() + " has paging param " + param);
      }
    }
  }

  @Test
  public void testGuideHasExactlyOneSectionPerTool() throws IOException {
    String guide = loadSemanticsGuide();
    Map<String, String> sections = parseToolSections(guide);
    for (String name : toolSpecNames) {
      assertTrue(sections.containsKey(name), "Guide missing section for " + name);
    }
    assertEquals(toolSpecNames.size(), sections.size(),
        "Guide has sections not in tool catalog: " + sections.keySet().stream()
            .filter(n -> !toolSpecNames.contains(n))
            .collect(Collectors.toList()));
  }

  @Test
  public void testGuideSectionsFollowTemplateHeadingsInOrder() throws IOException {
    for (Map.Entry<String, String> entry : parseToolSections(loadSemanticsGuide()).entrySet()) {
      String body = entry.getValue();
      int pos = 0;
      for (String heading : GUIDE_SECTION_HEADINGS) {
        int idx = body.indexOf(heading, pos);
        assertTrue(idx >= 0, entry.getKey() + " missing " + heading);
        pos = idx + heading.length();
      }
    }
  }

  @Test
  public void testGuideSummaryMatchesSchemaFirstSentence() throws IOException {
    LlmToolSpecFactory factory = new LlmToolSpecFactory();
    Map<String, String> sections = parseToolSections(loadSemanticsGuide());
    for (ToolSpec spec : factory.getToolSpecs()) {
      String expected = schemaSummaryFirstSentence(spec.getDescription());
      Matcher m = Pattern.compile("\\*\\*Summary\\.\\*\\* (.+?)(?=\\n\\*\\*)", Pattern.DOTALL)
          .matcher(sections.get(spec.getName()));
      assertTrue(m.find(), spec.getName() + " missing Summary");
      String actual = m.group(1).replaceAll("\\s+", " ").trim();
      assertEquals(expected, actual, spec.getName());
    }
  }

  @Test
  public void testGuideSectionsDoNotContainPlaceholderText() throws IOException {
    for (Map.Entry<String, String> entry : parseToolSections(loadSemanticsGuide()).entrySet()) {
      String body = entry.getValue().toLowerCase();
      assertFalse(body.contains("parameters appropriate"), entry.getKey());
      assertFalse(body.contains("appropriate to the user query"), entry.getKey());
    }
  }

  @Test
  public void testGuideExamplesHaveCallResultAnswer() throws IOException {
    for (Map.Entry<String, String> entry : parseToolSections(loadSemanticsGuide()).entrySet()) {
      String example = entry.getValue().substring(entry.getValue().indexOf("**Example.**"));
      assertTrue(example.contains("Call: `"), entry.getKey());
      assertTrue(example.contains("{") && example.contains("}"), entry.getKey() + " Call JSON");
      assertTrue(example.contains("Result (abbreviated):"), entry.getKey());
      assertTrue(example.contains("Answer:"), entry.getKey());
    }
  }

  @Test
  public void testGuideErrorsEndWithFullStop() throws IOException {
    for (Map.Entry<String, String> entry : parseToolSections(loadSemanticsGuide()).entrySet()) {
      Matcher matcher = Pattern.compile("\\*\\*Errors and edge cases\\.\\*\\* (.+?)(\\*\\*Example\\.\\*\\*|\\Z)",
          Pattern.DOTALL).matcher(entry.getValue());
      assertTrue(matcher.find(), entry.getKey());
      String errors = matcher.group(1).trim().replaceAll("\\s+", " ");
      assertTrue(errors.endsWith("."), entry.getKey() + ": " + errors);
    }
  }

  @Test
  public void testGuideSectionsHaveNoInternalBlankLines() throws IOException {
    for (Map.Entry<String, String> entry : parseToolSections(loadSemanticsGuide()).entrySet()) {
      for (String line : entry.getValue().split("\n")) {
        assertFalse(StringUtils.isBlank(line), entry.getKey() + " contains a blank line inside the section");
      }
    }
  }

  @Test
  public void testNonListToolsDoNotMentionTruncation() throws IOException {
    LlmToolSpecFactory factory = new LlmToolSpecFactory();
    Map<String, String> sections = parseToolSections(loadSemanticsGuide());
    Pattern truncation = Pattern.compile("(?i)(first page|truncat)");
    for (ToolSpec spec : factory.getToolSpecs()) {
      if (spec.getParametersSchema().containsKey("limit")) {
        continue;
      }
      assertFalse(truncation.matcher(sections.get(spec.getName())).find(), spec.getName());
    }
  }

  @Test
  public void testSemanticsGuideWithinSizeBudget() throws IOException {
    String guide = loadSemanticsGuide();
    int bytes = guide.getBytes(StandardCharsets.UTF_8).length;
    assertTrue(bytes <= MAX_GUIDE_BYTES, "Guide is " + bytes + " bytes (max " + MAX_GUIDE_BYTES + ")");
  }

  private static String schemaSummaryFirstSentence(String description) {
    String summary = description.split("\\. Use for:", 2)[0].trim();
    if (!summary.endsWith(".")) {
      summary = summary + ".";
    }
    return summary;
  }

  private static String loadSemanticsGuide() throws IOException {
    try (InputStream in = TestReconToolCatalogConsistency.class.getClassLoader()
        .getResourceAsStream("chatbot/recon-tool-semantics.md")) {
      if (in == null) {
        throw new IOException("chatbot/recon-tool-semantics.md not on classpath");
      }
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
  }

  private static Map<String, String> parseToolSections(String guide) throws IOException {
    Matcher matcher = TOOL_SECTION.matcher(guide);
    List<String> names = new ArrayList<>();
    List<Integer> bodyStarts = new ArrayList<>();
    while (matcher.find()) {
      names.add(matcher.group(1));
      bodyStarts.add(matcher.end());
    }
    Map<String, String> sections = new LinkedHashMap<>();
    int section6End = guide.indexOf("\n---\n\n## 7.");
    if (section6End < 0) {
      throw new IOException("Guide section 6 end marker not found");
    }
    for (int i = 0; i < names.size(); i++) {
      int bodyStart = bodyStarts.get(i);
      int bodyEnd = i + 1 < bodyStarts.size()
          ? guide.indexOf("### `", bodyStart)
          : section6End;
      sections.put(names.get(i), guide.substring(bodyStart, bodyEnd).trim());
    }
    return sections;
  }

  @Test
  public void testRequiredToolParameters() {
    Map<String, List<String>> required = new HashMap<>();
    for (ToolSpec spec : new LlmToolSpecFactory().getToolSpecs()) {
      required.put(spec.getName(), spec.getRequired());
    }
    assertEquals(Collections.singletonList("startPrefix"), required.get("api_v1_keys_listKeys"));
    assertEquals(Collections.singletonList("state"),
        required.get("api_v1_containers_unhealthy_state"));
    assertEquals(Collections.singletonList("containerId"), required.get("api_v1_containers_keys"));
    assertEquals(Collections.singletonList("containerId"), required.get("api_v1_containers_replicaHistory"));
    assertEquals(Collections.singletonList("component"), required.get("api_v1_pendingDeletion"));
    for (String name : new String[] {"api_v1_namespace_summary", "api_v1_namespace_usage",
        "api_v1_namespace_quota", "api_v1_namespace_dist"}) {
      assertEquals(Collections.singletonList("path"), required.get(name), name);
    }
    assertTrue(required.get("api_v1_clusterState").isEmpty());
  }
}
