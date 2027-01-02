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

package org.apache.hadoop.ozone.om.multitenant;

import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_KERBEROS_KEYTAB_FILE_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_KERBEROS_PRINCIPAL_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_RANGER_HTTPS_ADDRESS_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_RANGER_SERVICE;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.sun.jersey.api.client.ClientResponse;
import java.io.IOException;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.hdds.conf.InMemoryConfigurationForTesting;
import org.apache.hadoop.hdds.conf.MutableConfigurationSource;
import org.apache.hadoop.ozone.om.multitenant.MultiTenantAccessController.Acl;
import org.apache.hadoop.ozone.om.multitenant.MultiTenantAccessController.Policy;
import org.apache.hadoop.ozone.om.multitenant.MultiTenantAccessController.Role;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer.ACLType;
import org.apache.hadoop.security.authentication.util.KerberosName;
import org.apache.ranger.RangerClient;
import org.apache.ranger.RangerServiceException;
import org.apache.ranger.plugin.model.RangerPolicy;
import org.apache.ranger.plugin.model.RangerRole;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link RangerClientMultiTenantAccessController} that use a
 * mock {@link RangerClient} instead of a live Ranger endpoint.
 */
class TestRangerClientMultiTenantAccessControllerMockClient {

  private static final String RANGER_SERVICE = "cm_ozone";
  private static final String ROLE_NAME = "tenant-role";
  private static final String POLICY_NAME = "tenant-policy";

  private RangerClient rangerClient;
  private RangerClientMultiTenantAccessController accessController;

  @BeforeEach
  public void setUpMocks() throws Exception {
    rangerClient = mock(RangerClient.class);
    MutableConfigurationSource conf = new InMemoryConfigurationForTesting();
    conf.set(OZONE_RANGER_HTTPS_ADDRESS_KEY, "https://localhost:6182/");
    conf.set(OZONE_RANGER_SERVICE, RANGER_SERVICE);
    conf.set(OZONE_OM_KERBEROS_PRINCIPAL_KEY, "om/_HOST@EXAMPLE.COM");
    conf.set(OZONE_OM_KERBEROS_KEYTAB_FILE_KEY, "/path/to/ozone.keytab");

    // Initialize Kerberos name rules before creating the controller
    KerberosName.setRules(
        "RULE:[2:$1@$0](.*@EXAMPLE.COM)s/@.*//\n" +
           "DEFAULT");
    accessController = new RangerClientMultiTenantAccessController(conf);

    Field clientField = RangerClientMultiTenantAccessController.class.getDeclaredField("client");
    clientField.setAccessible(true);
    clientField.set(accessController, rangerClient);
  }

  private static RangerServiceException rseWith(ClientResponse.Status status, String message) {
    RangerServiceException rse = mock(RangerServiceException.class);
    when(rse.getStatus()).thenReturn(status);
    when(rse.getMessage()).thenReturn(message);
    return rse;
  }

  private static Role buildSampleRole() {
    return new Role.Builder()
        .setName(ROLE_NAME)
        .setDescription("Requested description")
        .addUser("alice", false)
        .addUser("bob", true)
        .addRole("admin-role-1", true)
        .addRole("admin-role-2", false)
        .build();
  }

  private static RangerRole buildMatchingRangerRole() {
    RangerRole existing = new RangerRole();
    existing.setId(42L);
    existing.setGuid("role-guid-123");
    existing.setVersion(7L);
    existing.setCreateTime(new Date(1000L));
    existing.setUpdateTime(new Date(2000L));
    existing.setCreatedBy("other-admin");
    existing.setUpdatedBy("other-admin");
    existing.setCreatedByUser("other-admin");
    existing.setName(ROLE_NAME);
    existing.setDescription("Normalized server description");
    existing.setIsEnabled(true);
    // Reordered members relative to buildSampleRole()
    existing.setUsers(new ArrayList<>(Arrays.asList(
        new RangerRole.RoleMember("bob", true),
        new RangerRole.RoleMember("alice", false))));
    existing.setRoles(new ArrayList<>(Arrays.asList(
        new RangerRole.RoleMember("admin-role-2", false),
        new RangerRole.RoleMember("admin-role-1", true))));
    existing.setGroups(new ArrayList<>());
    return existing;
  }

  private static Policy buildSamplePolicy() {
    return new Policy.Builder()
        .setName(POLICY_NAME)
        .setDescription("Requested policy description")
        .addVolumes(Arrays.asList("vol1", "vol2"))
        .addBuckets(Arrays.asList("b1", "b2"))
        .addKeys(Arrays.asList("k1", "k2"))
        .addLabels(Arrays.asList("label-a", "label-b"))
        .addUserAcl("{OWNER}", Arrays.asList(Acl.allow(ACLType.READ), Acl.allow(ACLType.WRITE)))
        .addRoleAcl(ROLE_NAME, Arrays.asList(Acl.allow(ACLType.LIST), Acl.allow(ACLType.READ_ACL)))
        .build();
  }

  private static RangerPolicy buildMatchingRangerPolicy() {
    RangerPolicy existing = new RangerPolicy();
    existing.setId(99L);
    existing.setGuid("policy-guid-456");
    existing.setVersion(3L);
    existing.setCreateTime(new Date(1000L));
    existing.setUpdateTime(new Date(2000L));
    existing.setCreatedBy("other-admin");
    existing.setUpdatedBy("other-admin");
    existing.setName(POLICY_NAME);
    existing.setService(RANGER_SERVICE);
    existing.setDescription("Normalized policy description");
    existing.setIsEnabled(true);
    existing.setPolicyType(RangerPolicy.POLICY_TYPE_ACCESS);
    existing.setIsDenyAllElse(false);
    existing.setZoneName("");
    // Reordered labels and resource values relative to buildSamplePolicy()
    existing.setPolicyLabels(new ArrayList<>(Arrays.asList("label-b", "label-a")));

    Map<String, RangerPolicy.RangerPolicyResource> resources = new HashMap<>();
    resources.put("volume", new RangerPolicy.RangerPolicyResource(
        new ArrayList<>(Arrays.asList("vol2", "vol1")), false, false));
    resources.put("bucket", new RangerPolicy.RangerPolicyResource(
        new ArrayList<>(Arrays.asList("b2", "b1")), false, false));
    resources.put("key", new RangerPolicy.RangerPolicyResource(
        new ArrayList<>(Arrays.asList("k2", "k1")), false, false));
    existing.setResources(resources);

    // Reordered policyItems and accesses
    RangerPolicy.RangerPolicyItem roleItem = new RangerPolicy.RangerPolicyItem();
    roleItem.setRoles(new ArrayList<>(Collections.singletonList(ROLE_NAME)));
    roleItem.setAccesses(new ArrayList<>(Arrays.asList(
        new RangerPolicy.RangerPolicyItemAccess("read_acl", true),
        new RangerPolicy.RangerPolicyItemAccess("list", true))));
    roleItem.setGroups(new ArrayList<>());
    roleItem.setUsers(new ArrayList<>());
    roleItem.setDelegateAdmin(false);

    RangerPolicy.RangerPolicyItem userItem = new RangerPolicy.RangerPolicyItem();
    userItem.setUsers(new ArrayList<>(Collections.singletonList("{OWNER}")));
    userItem.setAccesses(new ArrayList<>(Arrays.asList(
        new RangerPolicy.RangerPolicyItemAccess("write", true),
        new RangerPolicy.RangerPolicyItemAccess("read", true))));
    userItem.setGroups(new ArrayList<>());
    userItem.setRoles(new ArrayList<>());
    userItem.setDelegateAdmin(false);

    existing.setPolicyItems(new ArrayList<>(Arrays.asList(roleItem, userItem)));
    existing.setDenyPolicyItems(new ArrayList<>());
    existing.setAllowExceptions(new ArrayList<>());
    existing.setDenyExceptions(new ArrayList<>());
    return existing;
  }

  @Test
  public void testDeleteRoleAbsentRoleRanger28Workaround() throws Exception {
    // Ranger 2.8 returns HTTP 400 with "does not exist" message when role is missing.
    RangerServiceException rse = rseWith(
        ClientResponse.Status.BAD_REQUEST, "Role with name 'tenant-role' does not exist");

    doThrow(rse).when(rangerClient)
        .deleteRole(anyString(), anyString(), anyString());

    assertDoesNotThrow(() -> accessController.deleteRole(ROLE_NAME));
  }

  @Test
  public void testDeleteRoleAbsentRoleCaseInsensitive() throws Exception {
    // Verify case-normalization handles uppercase/mixed-case responses.
    RangerServiceException rse = rseWith(
        ClientResponse.Status.BAD_REQUEST, "ROLE WITH NAME 'tenant-role' DOES NOT EXIST");

    doThrow(rse).when(rangerClient)
        .deleteRole(anyString(), anyString(), anyString());

    assertDoesNotThrow(() -> accessController.deleteRole(ROLE_NAME));
  }

  @Test
  public void testDeleteRoleUnrelated400Propagates() throws Exception {
    // Unrelated HTTP 400 (e.g. role referenced by policy) MUST propagate.
    RangerServiceException rse = rseWith(
        ClientResponse.Status.BAD_REQUEST, "Role 'tenant-role' is currently in use by policy 'p1'");

    doThrow(rse).when(rangerClient)
        .deleteRole(anyString(), anyString(), anyString());

    assertThrows(IOException.class, () -> accessController.deleteRole(ROLE_NAME));
  }

  @Test
  public void testDeleteRoleGenuine404TreatedAsIdempotent() throws Exception {
    // Standard HTTP 404 for missing role should pass silently.
    RangerServiceException rse = rseWith(ClientResponse.Status.NOT_FOUND, null);

    doThrow(rse).when(rangerClient)
        .deleteRole(anyString(), anyString(), anyString());

    assertDoesNotThrow(() -> accessController.deleteRole(ROLE_NAME));
  }

  @Test
  public void testCreatePolicyFailFastOnNullStatus() throws Exception {
    RangerServiceException rse = mock(RangerServiceException.class);
    when(rangerClient.createPolicy(any())).thenThrow(rse);

    Policy policy = new Policy.Builder()
        .setName(POLICY_NAME)
        .addUserAcl("user", Collections.singletonList(Acl.allow(ACLType.READ)))
        .addRoleAcl("role", Collections.singletonList(Acl.allow(ACLType.READ)))
        .build();
    assertThrows(IOException.class, () -> accessController.createPolicy(policy));
    verify(rangerClient, never()).getPolicy(anyString(), anyString());
  }

  @Test
  public void testCreateRoleFailFastOnNullStatus() throws Exception {
    RangerServiceException rse = mock(RangerServiceException.class);
    when(rangerClient.createRole(anyString(), any())).thenThrow(rse);

    Role role = new Role.Builder().setName(ROLE_NAME).build();
    assertThrows(IOException.class, () -> accessController.createRole(role));
    verify(rangerClient, never()).getRole(anyString(), anyString(), anyString());
  }

  // -------------------------------------------------------------------------
  // State-aware createRole tests
  // -------------------------------------------------------------------------

  @Test
  public void testCreateRoleDuplicate400MatchingReorderedStateSucceeds() throws Exception {
    RangerServiceException rse = rseWith(
        ClientResponse.Status.BAD_REQUEST, "Role with name 'tenant-role' already exists");
    when(rangerClient.createRole(anyString(), any())).thenThrow(rse);
    when(rangerClient.getRole(anyString(), anyString(), anyString()))
        .thenReturn(buildMatchingRangerRole());

    Role result = accessController.createRole(buildSampleRole());
    assertEquals(ROLE_NAME, result.getName());
    assertEquals(42L, result.getId().orElse(-1L));
    verify(rangerClient, times(1)).getRole(ROLE_NAME, "om", RANGER_SERVICE);
  }

  @Test
  public void testCreateRoleDuplicate409MatchingStateSucceeds() throws Exception {
    RangerServiceException rse = rseWith(ClientResponse.Status.CONFLICT, "Conflict");
    when(rangerClient.createRole(anyString(), any())).thenThrow(rse);
    when(rangerClient.getRole(anyString(), anyString(), anyString()))
        .thenReturn(buildMatchingRangerRole());

    Role result = accessController.createRole(buildSampleRole());
    assertEquals(42L, result.getId().orElse(-1L));
    verify(rangerClient, times(1)).getRole(ROLE_NAME, "om", RANGER_SERVICE);
  }

  @Test
  public void testCreateRoleDuplicateMessageCaseInsensitive() throws Exception {
    RangerServiceException rse = rseWith(
        ClientResponse.Status.BAD_REQUEST, "ROLE WITH NAME 'tenant-role' ALREADY EXISTS");
    when(rangerClient.createRole(anyString(), any())).thenThrow(rse);
    when(rangerClient.getRole(anyString(), anyString(), anyString()))
        .thenReturn(buildMatchingRangerRole());

    Role result = accessController.createRole(buildSampleRole());
    assertEquals(42L, result.getId().orElse(-1L));
  }

  @Test
  public void testCreateRoleDuplicateDriftedExtraUserThrows() throws Exception {
    RangerRole existing = buildMatchingRangerRole();
    existing.getUsers().add(new RangerRole.RoleMember("mallory", false));
    RangerServiceException rse = rseWith(ClientResponse.Status.BAD_REQUEST, "Role already exists");
    when(rangerClient.createRole(anyString(), any())).thenThrow(rse);
    when(rangerClient.getRole(anyString(), anyString(), anyString())).thenReturn(existing);

    assertThrows(IOException.class, () -> accessController.createRole(buildSampleRole()));
  }

  @Test
  public void testCreateRoleDuplicateDriftedMissingUserThrows() throws Exception {
    RangerRole existing = buildMatchingRangerRole();
    existing.setUsers(new ArrayList<>(Collections.singletonList(
        new RangerRole.RoleMember("bob", true))));
    RangerServiceException rse = rseWith(ClientResponse.Status.BAD_REQUEST, "Role already exists");
    when(rangerClient.createRole(anyString(), any())).thenThrow(rse);
    when(rangerClient.getRole(anyString(), anyString(), anyString())).thenReturn(existing);

    assertThrows(IOException.class, () -> accessController.createRole(buildSampleRole()));
  }

  @Test
  public void testCreateRoleDuplicateDriftedUserAdminFlagThrows() throws Exception {
    RangerRole existing = buildMatchingRangerRole();
    existing.setUsers(new ArrayList<>(Arrays.asList(
        new RangerRole.RoleMember("alice", true),
        new RangerRole.RoleMember("bob", true))));
    RangerServiceException rse = rseWith(ClientResponse.Status.BAD_REQUEST, "Role already exists");
    when(rangerClient.createRole(anyString(), any())).thenThrow(rse);
    when(rangerClient.getRole(anyString(), anyString(), anyString())).thenReturn(existing);

    assertThrows(IOException.class, () -> accessController.createRole(buildSampleRole()));
  }

  @Test
  public void testCreateRoleDuplicateDriftedExtraGroupThrows() throws Exception {
    RangerRole existing = buildMatchingRangerRole();
    existing.setGroups(new ArrayList<>(Collections.singletonList(
        new RangerRole.RoleMember("extra-group", false))));
    RangerServiceException rse = rseWith(ClientResponse.Status.BAD_REQUEST, "Role already exists");
    when(rangerClient.createRole(anyString(), any())).thenThrow(rse);
    when(rangerClient.getRole(anyString(), anyString(), anyString())).thenReturn(existing);

    assertThrows(IOException.class, () -> accessController.createRole(buildSampleRole()));
  }

  @Test
  public void testCreateRoleDuplicateDriftedSubRoleThrows() throws Exception {
    RangerRole existing = buildMatchingRangerRole();
    existing.setRoles(new ArrayList<>(Arrays.asList(
        new RangerRole.RoleMember("admin-role-1", false),
        new RangerRole.RoleMember("admin-role-2", false))));
    RangerServiceException rse = rseWith(ClientResponse.Status.BAD_REQUEST, "Role already exists");
    when(rangerClient.createRole(anyString(), any())).thenThrow(rse);
    when(rangerClient.getRole(anyString(), anyString(), anyString())).thenReturn(existing);

    assertThrows(IOException.class, () -> accessController.createRole(buildSampleRole()));
  }

  @Test
  public void testCreateRoleDuplicateDriftedMissingSubRoleThrows() throws Exception {
    RangerRole existing = buildMatchingRangerRole();
    existing.setRoles(new ArrayList<>(Collections.singletonList(
        new RangerRole.RoleMember("admin-role-1", true))));
    RangerServiceException rse = rseWith(ClientResponse.Status.BAD_REQUEST, "Role already exists");
    when(rangerClient.createRole(anyString(), any())).thenThrow(rse);
    when(rangerClient.getRole(anyString(), anyString(), anyString())).thenReturn(existing);

    assertThrows(IOException.class, () -> accessController.createRole(buildSampleRole()));
  }

  @Test
  public void testCreateRoleDuplicateDisabledThrows() throws Exception {
    RangerRole existing = buildMatchingRangerRole();
    existing.setIsEnabled(false);
    RangerServiceException rse = rseWith(ClientResponse.Status.BAD_REQUEST, "Role already exists");
    when(rangerClient.createRole(anyString(), any())).thenThrow(rse);
    when(rangerClient.getRole(anyString(), anyString(), anyString())).thenReturn(existing);

    assertThrows(IOException.class, () -> accessController.createRole(buildSampleRole()));
  }

  @Test
  public void testCreateRoleDuplicateGetFails404And500() throws Exception {
    RangerServiceException conflict = rseWith(ClientResponse.Status.CONFLICT, "Role already exists");
    RangerServiceException notFound = rseWith(ClientResponse.Status.NOT_FOUND, "Not found");
    RangerServiceException serverError = rseWith(ClientResponse.Status.INTERNAL_SERVER_ERROR, "Server error");

    doThrow(conflict).when(rangerClient).createRole(anyString(), any());
    doThrow(notFound).when(rangerClient).getRole(anyString(), anyString(), anyString());
    assertThrows(IOException.class, () -> accessController.createRole(buildSampleRole()));

    doThrow(serverError).when(rangerClient).getRole(anyString(), anyString(), anyString());
    assertThrows(IOException.class, () -> accessController.createRole(buildSampleRole()));
  }

  @Test
  public void testCreateRoleUnrelatedErrorsSkipGetRole() throws Exception {
    List<RangerServiceException> errors = Arrays.asList(
        rseWith(ClientResponse.Status.BAD_REQUEST, "Invalid role name"),
        rseWith(ClientResponse.Status.UNAUTHORIZED, "Unauthorized"),
        rseWith(ClientResponse.Status.INTERNAL_SERVER_ERROR, "Role already exists"));
    for (RangerServiceException error : errors) {
      doThrow(error).when(rangerClient).createRole(anyString(), any());
      assertThrows(IOException.class, () -> accessController.createRole(buildSampleRole()));
    }
    verify(rangerClient, never()).getRole(anyString(), anyString(), anyString());
  }

  // -------------------------------------------------------------------------
  // State-aware createPolicy tests
  // -------------------------------------------------------------------------

  @Test
  public void testCreatePolicyDuplicate400MatchingReorderedStateSucceeds() throws Exception {
    RangerServiceException rse = rseWith(
        ClientResponse.Status.BAD_REQUEST, "Another policy already exists for matching resource");
    when(rangerClient.createPolicy(any())).thenThrow(rse);
    when(rangerClient.getPolicy(anyString(), anyString()))
        .thenReturn(buildMatchingRangerPolicy());

    Policy result = accessController.createPolicy(buildSamplePolicy());
    assertEquals(POLICY_NAME, result.getName());
    assertEquals(99L, result.getId());
    verify(rangerClient, times(1)).getPolicy(RANGER_SERVICE, POLICY_NAME);
  }

  @Test
  public void testCreatePolicyDuplicate409MatchingStateSucceeds() throws Exception {
    RangerServiceException rse = rseWith(ClientResponse.Status.CONFLICT, "Conflict");
    when(rangerClient.createPolicy(any())).thenThrow(rse);
    when(rangerClient.getPolicy(anyString(), anyString()))
        .thenReturn(buildMatchingRangerPolicy());

    Policy result = accessController.createPolicy(buildSamplePolicy());
    assertEquals(99L, result.getId());
    verify(rangerClient, times(1)).getPolicy(RANGER_SERVICE, POLICY_NAME);
  }

  @Test
  public void testCreatePolicyDuplicateMessageCaseInsensitive() throws Exception {
    RangerServiceException rse = rseWith(
        ClientResponse.Status.BAD_REQUEST, "POLICY 'tenant-policy' ALREADY EXISTS");
    when(rangerClient.createPolicy(any())).thenThrow(rse);
    when(rangerClient.getPolicy(anyString(), anyString()))
        .thenReturn(buildMatchingRangerPolicy());

    Policy result = accessController.createPolicy(buildSamplePolicy());
    assertEquals(99L, result.getId());
  }

  @Test
  public void testCreatePolicyDuplicateDriftedResourceThrows() throws Exception {
    RangerPolicy existing = buildMatchingRangerPolicy();
    existing.getResources().get("volume").setValues(new ArrayList<>(Arrays.asList("vol1", "vol3")));
    RangerServiceException rse = rseWith(ClientResponse.Status.BAD_REQUEST, "Policy already exists");
    when(rangerClient.createPolicy(any())).thenThrow(rse);
    when(rangerClient.getPolicy(anyString(), anyString())).thenReturn(existing);

    assertThrows(IOException.class, () -> accessController.createPolicy(buildSamplePolicy()));
  }

  @Test
  public void testCreatePolicyDuplicateDriftedResourceFlagsThrows() throws Exception {
    RangerPolicy existing = buildMatchingRangerPolicy();
    existing.getResources().get("volume").setIsExcludes(true);
    RangerServiceException rse = rseWith(ClientResponse.Status.BAD_REQUEST, "Policy already exists");
    when(rangerClient.createPolicy(any())).thenThrow(rse);
    when(rangerClient.getPolicy(anyString(), anyString())).thenReturn(existing);

    assertThrows(IOException.class, () -> accessController.createPolicy(buildSamplePolicy()));

    RangerPolicy existingRecursive = buildMatchingRangerPolicy();
    existingRecursive.getResources().get("volume").setIsRecursive(true);
    when(rangerClient.getPolicy(anyString(), anyString())).thenReturn(existingRecursive);

    assertThrows(IOException.class, () -> accessController.createPolicy(buildSamplePolicy()));
  }

  @Test
  public void testCreatePolicyDuplicateDriftedAccessThrows() throws Exception {
    RangerPolicy existing = buildMatchingRangerPolicy();
    existing.getPolicyItems().get(0).setAccesses(new ArrayList<>(Arrays.asList(
        new RangerPolicy.RangerPolicyItemAccess("all", true),
        new RangerPolicy.RangerPolicyItemAccess("list", true))));
    RangerServiceException rse = rseWith(ClientResponse.Status.BAD_REQUEST, "Policy already exists");
    when(rangerClient.createPolicy(any())).thenThrow(rse);
    when(rangerClient.getPolicy(anyString(), anyString())).thenReturn(existing);

    assertThrows(IOException.class, () -> accessController.createPolicy(buildSamplePolicy()));

    RangerPolicy existingDenied = buildMatchingRangerPolicy();
    existingDenied.getPolicyItems().get(0).setAccesses(new ArrayList<>(Arrays.asList(
        new RangerPolicy.RangerPolicyItemAccess("read_acl", false),
        new RangerPolicy.RangerPolicyItemAccess("list", true))));
    when(rangerClient.getPolicy(anyString(), anyString())).thenReturn(existingDenied);

    assertThrows(IOException.class, () -> accessController.createPolicy(buildSamplePolicy()));
  }

  @Test
  public void testCreatePolicyDuplicateDriftedPrincipalsThrows() throws Exception {
    RangerServiceException rse = rseWith(ClientResponse.Status.BAD_REQUEST, "Policy already exists");
    when(rangerClient.createPolicy(any())).thenThrow(rse);

    // Extra user in existing policy (even though fromRangerPolicy drops users)
    RangerPolicy extraUser = buildMatchingRangerPolicy();
    extraUser.getPolicyItems().get(1).getUsers().add("mallory");
    when(rangerClient.getPolicy(anyString(), anyString())).thenReturn(extraUser);
    assertThrows(IOException.class, () -> accessController.createPolicy(buildSamplePolicy()));

    // Extra group in existing policy
    RangerPolicy extraGroup = buildMatchingRangerPolicy();
    extraGroup.getPolicyItems().get(0).getGroups().add("evil-group");
    when(rangerClient.getPolicy(anyString(), anyString())).thenReturn(extraGroup);
    assertThrows(IOException.class, () -> accessController.createPolicy(buildSamplePolicy()));

    // Missing role
    RangerPolicy extraRole = buildMatchingRangerPolicy();
    extraRole.getPolicyItems().get(0).getRoles().add("extra-role");
    when(rangerClient.getPolicy(anyString(), anyString())).thenReturn(extraRole);
    assertThrows(IOException.class, () -> accessController.createPolicy(buildSamplePolicy()));
  }

  @Test
  public void testCreatePolicyDuplicateDisabledThrows() throws Exception {
    RangerPolicy existing = buildMatchingRangerPolicy();
    existing.setIsEnabled(false);
    RangerServiceException rse = rseWith(ClientResponse.Status.BAD_REQUEST, "Policy already exists");
    when(rangerClient.createPolicy(any())).thenThrow(rse);
    when(rangerClient.getPolicy(anyString(), anyString())).thenReturn(existing);

    assertThrows(IOException.class, () -> accessController.createPolicy(buildSamplePolicy()));
  }

  @Test
  public void testCreatePolicyDuplicateDenyItemsOrDenyAllElseThrows() throws Exception {
    RangerServiceException rse = rseWith(ClientResponse.Status.BAD_REQUEST, "Policy already exists");
    when(rangerClient.createPolicy(any())).thenThrow(rse);

    RangerPolicy withDenyItem = buildMatchingRangerPolicy();
    withDenyItem.setDenyPolicyItems(new ArrayList<>(
        Collections.singletonList(new RangerPolicy.RangerPolicyItem())));
    when(rangerClient.getPolicy(anyString(), anyString())).thenReturn(withDenyItem);
    assertThrows(IOException.class, () -> accessController.createPolicy(buildSamplePolicy()));

    RangerPolicy withDenyAllElse = buildMatchingRangerPolicy();
    withDenyAllElse.setIsDenyAllElse(true);
    when(rangerClient.getPolicy(anyString(), anyString())).thenReturn(withDenyAllElse);
    assertThrows(IOException.class, () -> accessController.createPolicy(buildSamplePolicy()));
  }

  @Test
  public void testCreatePolicyDuplicateDriftedLabelsThrows() throws Exception {
    RangerPolicy existing = buildMatchingRangerPolicy();
    existing.setPolicyLabels(new ArrayList<>(Collections.singletonList("label-a")));
    RangerServiceException rse = rseWith(ClientResponse.Status.BAD_REQUEST, "Policy already exists");
    when(rangerClient.createPolicy(any())).thenThrow(rse);
    when(rangerClient.getPolicy(anyString(), anyString())).thenReturn(existing);

    assertThrows(IOException.class, () -> accessController.createPolicy(buildSamplePolicy()));
  }

  @Test
  public void testCreatePolicyDuplicateGetFails404And500() throws Exception {
    RangerServiceException conflict = rseWith(ClientResponse.Status.CONFLICT, "Policy already exists");
    RangerServiceException notFound = rseWith(ClientResponse.Status.NOT_FOUND, "Not found");
    RangerServiceException serverError = rseWith(ClientResponse.Status.INTERNAL_SERVER_ERROR, "Server error");

    doThrow(conflict).when(rangerClient).createPolicy(any());
    doThrow(notFound).when(rangerClient).getPolicy(anyString(), anyString());
    assertThrows(IOException.class, () -> accessController.createPolicy(buildSamplePolicy()));

    doThrow(serverError).when(rangerClient).getPolicy(anyString(), anyString());
    assertThrows(IOException.class, () -> accessController.createPolicy(buildSamplePolicy()));
  }

  @Test
  public void testCreatePolicyUnrelatedErrorsSkipGetPolicy() throws Exception {
    List<RangerServiceException> errors = Arrays.asList(
        rseWith(ClientResponse.Status.BAD_REQUEST, "Invalid resource specified"),
        rseWith(ClientResponse.Status.UNAUTHORIZED, "Unauthorized"),
        rseWith(ClientResponse.Status.INTERNAL_SERVER_ERROR, "Policy already exists"));
    for (RangerServiceException error : errors) {
      doThrow(error).when(rangerClient).createPolicy(any());
      assertThrows(IOException.class, () -> accessController.createPolicy(buildSamplePolicy()));
    }
    verify(rangerClient, never()).getPolicy(anyString(), anyString());
  }
}
