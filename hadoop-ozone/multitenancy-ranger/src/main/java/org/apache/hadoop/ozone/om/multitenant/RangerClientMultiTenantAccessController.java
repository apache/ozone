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
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_RANGER_HTTPS_ADMIN_API_PASSWD;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_RANGER_HTTPS_ADMIN_API_USER;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_RANGER_HTTPS_ADDRESS_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_RANGER_SERVICE;
import static org.apache.hadoop.security.UserGroupInformation.AuthenticationMethod;

import com.sun.jersey.api.client.ClientResponse;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.ozone.OmUtils;
import org.apache.hadoop.ozone.OzoneConsts;
import org.apache.hadoop.ozone.security.acl.IAccessAuthorizer;
import org.apache.hadoop.security.SecurityUtil;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.ranger.RangerClient;
import org.apache.ranger.RangerServiceException;
import org.apache.ranger.plugin.model.RangerBaseModelObject;
import org.apache.ranger.plugin.model.RangerPolicy;
import org.apache.ranger.plugin.model.RangerRole;
import org.apache.ranger.plugin.model.RangerService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Implementation of {@link MultiTenantAccessController} using the
 * {@link RangerClient} to communicate with Ranger.
 */
public class RangerClientMultiTenantAccessController implements
    MultiTenantAccessController {

  private static final Logger LOG = LoggerFactory
      .getLogger(RangerClientMultiTenantAccessController.class);

  private static final int HTTP_STATUS_CODE_UNAUTHORIZED = 401;
  private static final int HTTP_STATUS_CODE_BAD_REQUEST = 400;
  private static final int HTTP_STATUS_CODE_NOT_FOUND = 404;
  private static final int HTTP_STATUS_CODE_CONFLICT = 409;

  private final RangerClient client;
  private final String rangerServiceName;
  private final Map<IAccessAuthorizer.ACLType, String> aclToString;
  private final Map<String, IAccessAuthorizer.ACLType> stringToAcl;
  private final String omPrincipal;
  // execUser for Ranger
  private final String shortName;

  public RangerClientMultiTenantAccessController(ConfigurationSource conf)
      throws IOException {

    aclToString = MultiTenantAccessController.getRangerAclStrings();
    stringToAcl = new HashMap<>();
    aclToString.forEach((type, string) -> stringToAcl.put(string, type));

    // Should have passed the config checks in
    // OMMultiTenantManager#checkAndEnableMultiTenancy at this point.

    String rangerHttpsAddress = conf.get(OZONE_RANGER_HTTPS_ADDRESS_KEY);
    Objects.requireNonNull(rangerHttpsAddress);
    rangerServiceName = conf.get(OZONE_RANGER_SERVICE);
    Objects.requireNonNull(rangerServiceName);

    // Determine auth type (KERBEROS or SIMPLE)
    final String authType;
    final String usernameOrPrincipal;
    final String passwordOrKeytab;

    // If both OZONE_OM_RANGER_HTTPS_ADMIN_API_USER and
    //  OZONE_OM_RANGER_HTTPS_ADMIN_API_PASSWD are set, SIMPLE auth will be used
    String fallbackUsername = conf.get(OZONE_OM_RANGER_HTTPS_ADMIN_API_USER);
    String fallbackPassword = conf.get(OZONE_OM_RANGER_HTTPS_ADMIN_API_PASSWD);

    if (fallbackUsername != null && fallbackPassword != null) {
      // Both clear text username and password are set, use SIMPLE auth.
      authType = AuthenticationMethod.SIMPLE.name();

      usernameOrPrincipal = fallbackUsername;
      passwordOrKeytab = fallbackPassword;

      omPrincipal = fallbackUsername;
      shortName = fallbackUsername;
    } else {
      // Use KERBEROS auth.
      authType = AuthenticationMethod.KERBEROS.name();

      String configuredOmPrincipal = conf.get(OZONE_OM_KERBEROS_PRINCIPAL_KEY);
      Objects.requireNonNull(configuredOmPrincipal);

      // Replace _HOST pattern with host name in the Kerberos principal.
      // Ranger client currently does not do this automatically.
      omPrincipal = SecurityUtil.getServerPrincipal(
          configuredOmPrincipal, OmUtils.getOmAddress(conf).getHostName());
      final String keytabPath = conf.get(OZONE_OM_KERBEROS_KEYTAB_FILE_KEY);
      Objects.requireNonNull(keytabPath);

      // Convert to short name to be used in some Ranger requests
      shortName = UserGroupInformation.createRemoteUser(omPrincipal)
          .getShortUserName();

      usernameOrPrincipal = omPrincipal;
      passwordOrKeytab = keytabPath;
    }

    LOG.info("authType = {}, login user = {}", authType, usernameOrPrincipal);

    UserGroupInformation loginUser = UserGroupInformation.getLoginUser();
    try {
      client = new RangerClient(rangerHttpsAddress,
          authType, usernameOrPrincipal, passwordOrKeytab,
          rangerServiceName, OzoneConsts.OZONE);
    } finally {
      // set back the expected login user
      UserGroupInformation.setLoginUser(loginUser);
    }
  }

  /**
   * Check StatusCode from RangerServiceException and try to log helpful,
   * actionable messages.
   *
   * @param rse RangerServiceException
   */
  private void decodeRSEStatusCodes(RangerServiceException rse) {
    ClientResponse.Status status = rse.getStatus();
    if (status == null) {
      LOG.error("Request failure with no status provided.", rse);
    } else {
      switch (status.getStatusCode()) {
      case HTTP_STATUS_CODE_UNAUTHORIZED:
        LOG.error("Auth failure. Please double check Ranger-related configs");
        break;
      case HTTP_STATUS_CODE_BAD_REQUEST:
        LOG.error("Request failure. If this is an assign-user operation, "
            + "check if the user name exists in Ranger.");
        break;
      default:
        LOG.error("Other request failure. Status: {}", status);
      }
    }
  }

  /**
   * Returns true if the RangerServiceException indicates a not-found condition
   * (HTTP 404). Used to implement tolerant delete operations.
   */
  private static boolean isNotFoundException(RangerServiceException e) {
    return e.getStatus() != null
        && e.getStatus().getStatusCode() == HTTP_STATUS_CODE_NOT_FOUND;
  }

  /**
   * Returns true if the RangerServiceException indicates the role did not
   * exist at delete time, handling the Ranger 2.8 compatibility quirk.
   */
  private static boolean isRoleNotFoundException(RangerServiceException e) {
    if (isNotFoundException(e)) {
      return true;
    }
    if (e.getStatus() == null
        || e.getStatus().getStatusCode() != HTTP_STATUS_CODE_BAD_REQUEST) {
      return false;
    }
    String message = e.getMessage();
    if (message == null) {
      return false;
    }
    String lowerMessage = message.toLowerCase(Locale.ROOT);
    return lowerMessage.contains("role with name")
        && lowerMessage.contains("does not exist");
  }

  /**
   * Returns true if the RangerServiceException indicates a role already exists
   * (HTTP 409 or HTTP 400 with a role already-exists message).
   */
  private static boolean isRoleAlreadyExistsException(RangerServiceException e) {
    return isAlreadyExistsException(e, "role");
  }

  /**
   * Returns true if the RangerServiceException indicates a policy already exists
   * (HTTP 409 or HTTP 400 with a policy already-exists message).
   */
  private static boolean isPolicyAlreadyExistsException(RangerServiceException e) {
    return isAlreadyExistsException(e, "policy");
  }

  private static boolean isAlreadyExistsException(RangerServiceException e, String entityType) {
    if (e.getStatus() == null) {
      return false;
    }
    int statusCode = e.getStatus().getStatusCode();
    if (statusCode == HTTP_STATUS_CODE_CONFLICT) {
      return true;
    }
    if (statusCode != HTTP_STATUS_CODE_BAD_REQUEST) {
      return false;
    }
    String message = e.getMessage();
    if (message == null) {
      return false;
    }
    String lowerMessage = message.toLowerCase(Locale.ROOT);
    return lowerMessage.contains("already exists") && lowerMessage.contains(entityType);
  }

  // =========================================================================
  // Policy operations
  // =========================================================================

  @Override
  public Policy createPolicy(Policy policy) throws IOException {
    if (LOG.isDebugEnabled()) {
      LOG.debug("Sending create request for policy {} to Ranger.",
          policy.getName());
    }
    final RangerPolicy requestedPolicy = toRangerPolicy(policy);
    final RangerPolicy rangerPolicy;
    try {
      rangerPolicy = client.createPolicy(requestedPolicy);
    } catch (RangerServiceException e) {
      if (!isPolicyAlreadyExistsException(e)) {
        decodeRSEStatusCodes(e);
        throw new IOException(e);
      }
      final RangerPolicy existingPolicy;
      try {
        existingPolicy = client.getPolicy(rangerServiceName, policy.getName());
      } catch (RangerServiceException getEx) {
        decodeRSEStatusCodes(getEx);
        throw new IOException("Policy " + policy.getName()
            + " already exists in Ranger, but failed to fetch it for validation.", getEx);
      }
      if (existingPolicy == null) {
        throw new IOException("Policy " + policy.getName()
            + " already exists in Ranger, but lookup returned null.", e);
      }
      if (isSameRangerPolicy(requestedPolicy, existingPolicy)) {
        LOG.warn("Policy {} already exists in Ranger with matching state - reusing existing policy.",
            policy.getName());
        return fromRangerPolicy(existingPolicy);
      }
      throw new IOException("Policy " + policy.getName()
          + " already exists in Ranger with a different definition.", e);
    }
    return fromRangerPolicy(rangerPolicy);
  }

  @Override
  public Policy getPolicy(String policyName) throws IOException {
    if (LOG.isDebugEnabled()) {
      LOG.debug("Sending get request for policy {} to Ranger.",
          policyName);
    }
    final RangerPolicy rangerPolicy;
    try {
      rangerPolicy = client.getPolicy(rangerServiceName, policyName);
    } catch (RangerServiceException e) {
      decodeRSEStatusCodes(e);
      throw new IOException(e);
    }
    return fromRangerPolicy(rangerPolicy);
  }

  @Override
  public List<Policy> getLabeledPolicies(String label) throws IOException {
    if (LOG.isDebugEnabled()) {
      LOG.debug("Sending get request for policies with label {} to Ranger.",
          label);
    }
    Map<String, String> filterMap = new HashMap<>();
    filterMap.put("serviceName", rangerServiceName);
    filterMap.put("policyLabelsPartial", label);
    try {
      return client.findPolicies(filterMap).stream()
          .map(this::fromRangerPolicy)
          .collect(Collectors.toList());
    } catch (RangerServiceException e) {
      decodeRSEStatusCodes(e);
      throw new IOException(e);
    }
  }

  @Override
  public Policy updatePolicy(Policy policy) throws IOException {
    if (LOG.isDebugEnabled()) {
      LOG.debug("Sending update request for policy {} to Ranger.",
          policy.getName());
    }
    final RangerPolicy rangerPolicy;
    try {
      rangerPolicy = client.updatePolicy(rangerServiceName,
          policy.getName(), toRangerPolicy(policy));
    } catch (RangerServiceException e) {
      decodeRSEStatusCodes(e);
      throw new IOException(e);
    }
    return fromRangerPolicy(rangerPolicy);
  }

  @Override
  public void deletePolicy(String policyName) throws IOException {
    if (LOG.isDebugEnabled()) {
      LOG.debug("Sending delete request for policy {} to Ranger.",
          policyName);
    }
    try {
      client.deletePolicy(rangerServiceName, policyName);
    } catch (RangerServiceException e) {
      if (isNotFoundException(e)) {
        LOG.warn("Policy {} not found in Ranger during delete - assuming already deleted.",
            policyName);
        return;
      }
      decodeRSEStatusCodes(e);
      throw new IOException(e);
    }
  }

  // =========================================================================
  // Role operations
  // =========================================================================

  @Override
  public Role createRole(Role role) throws IOException {
    if (LOG.isDebugEnabled()) {
      LOG.debug("Sending create request for role {} to Ranger.",
          role.getName());
    }
    final RangerRole requestedRole = toRangerRole(role, shortName);
    final RangerRole rangerRole;
    try {
      rangerRole = client.createRole(rangerServiceName, requestedRole);
    } catch (RangerServiceException e) {
      if (!isRoleAlreadyExistsException(e)) {
        decodeRSEStatusCodes(e);
        throw new IOException(e);
      }
      final RangerRole existingRole;
      try {
        existingRole = client.getRole(role.getName(), shortName, rangerServiceName);
      } catch (RangerServiceException getEx) {
        decodeRSEStatusCodes(getEx);
        throw new IOException("Role " + role.getName()
            + " already exists in Ranger, but failed to fetch it for validation.", getEx);
      }
      if (existingRole == null) {
        throw new IOException("Role " + role.getName()
            + " already exists in Ranger, but lookup returned null.", e);
      }
      if (isSameRangerRole(requestedRole, existingRole)) {
        LOG.warn("Role {} already exists in Ranger with matching state - reusing existing role.",
            role.getName());
        return fromRangerRole(existingRole);
      }
      throw new IOException("Role " + role.getName()
          + " already exists in Ranger with a different definition.", e);
    }
    return fromRangerRole(rangerRole);
  }

  @Override
  public Role getRole(String roleName) throws IOException {
    if (LOG.isDebugEnabled()) {
      LOG.debug("Sending get request for role {} to Ranger.",
          roleName);
    }
    final RangerRole rangerRole;
    try {
      rangerRole = client.getRole(roleName, shortName, rangerServiceName);
    } catch (RangerServiceException e) {
      decodeRSEStatusCodes(e);
      throw new IOException(e);
    }
    return fromRangerRole(rangerRole);
  }

  @Override
  public Role updateRole(long roleId, Role role) throws IOException {
    if (LOG.isDebugEnabled()) {
      LOG.debug("Sending update request for role ID {} to Ranger.",
          roleId);
    }
    final RangerRole rangerRole;
    try {
      rangerRole = client.updateRole(roleId, toRangerRole(role, shortName));
    } catch (RangerServiceException e) {
      decodeRSEStatusCodes(e);
      throw new IOException(e);
    }
    return fromRangerRole(rangerRole);
  }

  @Override
  public void deleteRole(String roleName) throws IOException {
    if (LOG.isDebugEnabled()) {
      LOG.debug("Sending delete request for role {} to Ranger.",
          roleName);
    }
    try {
      client.deleteRole(roleName, shortName, rangerServiceName);
    } catch (RangerServiceException e) {
      if (isRoleNotFoundException(e)) {
        LOG.warn("Role {} not found in Ranger during delete - assuming already deleted.",
            roleName);
        return;
      }
      decodeRSEStatusCodes(e);
      throw new IOException(e);
    }
  }

  @Override
  public long getRangerServicePolicyVersion() throws IOException {
    RangerService rangerOzoneService;
    try {
      rangerOzoneService = client.getService(rangerServiceName);
    } catch (RangerServiceException e) {
      decodeRSEStatusCodes(e);
      throw new IOException(e);
    }
    // If the login user doesn't have sufficient privilege, policyVersion field could be null in RangerService.
    final Long policyVersion = rangerOzoneService.getPolicyVersion();
    return policyVersion == null ? -1L : policyVersion;
  }

  // =========================================================================
  // Private conversion helpers
  // =========================================================================

  private static List<RangerRole.RoleMember> toRangerRoleMembers(
      Map<String, Boolean> members) {
    return members.entrySet().stream()
            .map(entry -> {
              final String princ = entry.getKey();
              final boolean isRoleAdmin = entry.getValue();
              return new RangerRole.RoleMember(princ, isRoleAdmin);
            })
            .collect(Collectors.toList());
  }

  private static List<String> fromRangerRoleMembers(
      Collection<RangerRole.RoleMember> members) {
    return members.stream()
        .map(rangerUser -> rangerUser.getName())
        .collect(Collectors.toList());
  }

  private static Role fromRangerRole(RangerRole rangerRole) {
    return new Role.Builder()
      .setID(rangerRole.getId())
      .setName(rangerRole.getName())
      .setDescription(rangerRole.getDescription())
      .addUsers(fromRangerRoleMembers(rangerRole.getUsers()))
      .setCreatedByUser(rangerRole.getCreatedByUser())
      .build();
  }

  private static RangerRole toRangerRole(Role role, String createdByUser) {
    RangerRole rangerRole = new RangerRole();
    rangerRole.setName(role.getName());
    rangerRole.setCreatedByUser(createdByUser);
    if (!role.getUsersMap().isEmpty()) {
      rangerRole.setUsers(toRangerRoleMembers(role.getUsersMap()));
    }
    if (!role.getRolesMap().isEmpty()) {
      rangerRole.setRoles(toRangerRoleMembers(role.getRolesMap()));
    }
    if (role.getDescription().isPresent()) {
      rangerRole.setDescription(role.getDescription().get());
    }
    return rangerRole;
  }

  private Policy fromRangerPolicy(RangerPolicy rangerPolicy) {
    Policy.Builder policyBuilder = new Policy.Builder();

    // Get roles and their ACLs from the policy.
    for (RangerPolicy.RangerPolicyItem policyItem:
        rangerPolicy.getPolicyItems()) {
      Collection<Acl> acls = new ArrayList<>();
      for (RangerPolicy.RangerPolicyItemAccess access:
           policyItem.getAccesses()) {
        if (access.getIsAllowed()) {
          acls.add(Acl.allow(stringToAcl.get(access.getType())));
        } else {
          acls.add(Acl.deny(stringToAcl.get(access.getType())));
        }
      }

      for (String roleName: policyItem.getRoles()) {
        policyBuilder.addRoleAcl(roleName, acls);
      }
    }

    // Add resources.
    for (Map.Entry<String, RangerPolicy.RangerPolicyResource> resource:
        rangerPolicy.getResources().entrySet()) {
      String resourceType = resource.getKey();
      List<String> resourceNames = resource.getValue().getValues();
      switch (resourceType) {
      case "volume":
        policyBuilder.addVolumes(resourceNames);
        break;
      case "bucket":
        policyBuilder.addBuckets(resourceNames);
        break;
      case "key":
        policyBuilder.addKeys(resourceNames);
        break;
      default:
        LOG.warn("Pulled Ranger policy with unknown resource type '{}' with" +
            " names '{}'", resourceType, String.join(",", resourceNames));
      }
    }

    policyBuilder.setName(rangerPolicy.getName())
        .setId(rangerPolicy.getId())
        .setDescription(rangerPolicy.getDescription())
        .addLabels(rangerPolicy.getPolicyLabels());

    return policyBuilder.build();
  }

  private RangerPolicy toRangerPolicy(Policy policy) {
    RangerPolicy rangerPolicy = new RangerPolicy();
    rangerPolicy.setName(policy.getName());
    rangerPolicy.setService(rangerServiceName);
    rangerPolicy.setPolicyLabels(new ArrayList<>(policy.getLabels()));

    // Add resources — always use new ArrayList to ensure mutability.
    Map<String, RangerPolicy.RangerPolicyResource> resource = new HashMap<>();
    if (!policy.getVolumes().isEmpty()) {
      RangerPolicy.RangerPolicyResource volumeResources =
          new RangerPolicy.RangerPolicyResource();
      volumeResources.setValues(new ArrayList<>(policy.getVolumes()));
      resource.put("volume", volumeResources);
    }
    if (!policy.getBuckets().isEmpty()) {
      RangerPolicy.RangerPolicyResource bucketResources =
          new RangerPolicy.RangerPolicyResource();
      bucketResources.setValues(new ArrayList<>(policy.getBuckets()));
      resource.put("bucket", bucketResources);
    }
    if (!policy.getKeys().isEmpty()) {
      RangerPolicy.RangerPolicyResource keyResources =
          new RangerPolicy.RangerPolicyResource();
      keyResources.setValues(new ArrayList<>(policy.getKeys()));
      resource.put("key", keyResources);
    }
    rangerPolicy.setService(rangerServiceName);
    rangerPolicy.setResources(resource);
    if (policy.getDescription().isPresent()) {
      rangerPolicy.setDescription(policy.getDescription().get());
    }

    // Use an explicit mutable ArrayList for policy items to prevent
    // UnsupportedOperationException when Ranger model returns unmodifiable list.
    List<RangerPolicy.RangerPolicyItem> policyItems = new ArrayList<>();

    // Add users to the policy.
    for (Map.Entry<String, Collection<Acl>> userAcls:
        policy.getUserAcls().entrySet()) {
      RangerPolicy.RangerPolicyItem item = new RangerPolicy.RangerPolicyItem();
      item.setUsers(new ArrayList<>(Collections.singletonList(userAcls.getKey())));

      // Use mutable ArrayList for accesses.
      List<RangerPolicy.RangerPolicyItemAccess> accesses = new ArrayList<>();
      for (Acl acl: userAcls.getValue()) {
        RangerPolicy.RangerPolicyItemAccess access =
            new RangerPolicy.RangerPolicyItemAccess();
        access.setIsAllowed(acl.isAllowed());
        access.setType(aclToString.get(acl.getAclType()));
        accesses.add(access);
      }
      item.setAccesses(accesses);
      policyItems.add(item);
    }

    // Add roles to the policy.
    for (Map.Entry<String, Collection<Acl>> roleAcls:
        policy.getRoleAcls().entrySet()) {
      RangerPolicy.RangerPolicyItem item = new RangerPolicy.RangerPolicyItem();
      item.setRoles(new ArrayList<>(Collections.singletonList(roleAcls.getKey())));

      // Use mutable ArrayList for accesses.
      List<RangerPolicy.RangerPolicyItemAccess> accesses = new ArrayList<>();
      for (Acl acl: roleAcls.getValue()) {
        RangerPolicy.RangerPolicyItemAccess access =
            new RangerPolicy.RangerPolicyItemAccess();
        access.setIsAllowed(acl.isAllowed());
        access.setType(aclToString.get(acl.getAclType()));
        accesses.add(access);
      }
      item.setAccesses(accesses);
      policyItems.add(item);
    }

    // Set the fully populated mutable list on rangerPolicy.
    rangerPolicy.setPolicyItems(policyItems);

    return rangerPolicy;
  }

  // =========================================================================
  // Semantic comparison helpers
  // =========================================================================

  /**
   * Compares two {@link RangerRole} instances semantically using the wire model
   * directly because {@link #fromRangerRole(RangerRole)} drops sub-roles, groups,
   * and {@code isAdmin} flags.
   *
   * <p>Server-generated metadata ({@code id}, {@code guid}, {@code createdBy},
   * {@code updatedBy}, {@code createTime}, {@code updateTime}, {@code version},
   * {@code createdByUser}) and {@code description} are ignored because
   * {@code description} is non-security-relevant text and may be normalized by
   * Ranger or operators.
   */
  private static boolean isSameRangerRole(RangerRole expected, RangerRole existing) {
    return Objects.equals(expected.getName(), existing.getName())
        && isEnabled(expected) == isEnabled(existing)
        && toSet(expected.getUsers()).equals(toSet(existing.getUsers()))
        && toSet(expected.getGroups()).equals(toSet(existing.getGroups()))
        && toSet(expected.getRoles()).equals(toSet(existing.getRoles()));
  }

  /**
   * Compares two {@link RangerPolicy} instances semantically using the wire model
   * directly because {@link #fromRangerPolicy(RangerPolicy)} drops users (such as
   * {@code {OWNER}}), groups, {@code isEnabled}, deny/exception items, resource
   * flags, and {@code isDenyAllElse}.
   *
   * <p>Server-generated metadata ({@code id}, {@code guid}, {@code createdBy},
   * {@code updatedBy}, {@code createTime}, {@code updateTime}, {@code version})
   * and {@code description} are ignored because {@code description} is
   * non-security-relevant text and may be normalized by Ranger or operators.
   */
  private static boolean isSameRangerPolicy(RangerPolicy expected, RangerPolicy existing) {
    return Objects.equals(expected.getName(), existing.getName())
        && Objects.equals(expected.getService(), existing.getService())
        && isEnabled(expected) == isEnabled(existing)
        && getEffectivePolicyType(expected) == getEffectivePolicyType(existing)
        && Boolean.TRUE.equals(expected.getIsDenyAllElse()) == Boolean.TRUE.equals(existing.getIsDenyAllElse())
        && normalizeZoneName(expected.getZoneName()).equals(normalizeZoneName(existing.getZoneName()))
        && toSet(expected.getPolicyLabels()).equals(toSet(existing.getPolicyLabels()))
        && hasSameResources(expected.getResources(), existing.getResources())
        && isNullOrEmpty(existing.getDenyPolicyItems()) && isNullOrEmpty(expected.getDenyPolicyItems())
        && isNullOrEmpty(existing.getAllowExceptions()) && isNullOrEmpty(expected.getAllowExceptions())
        && isNullOrEmpty(existing.getDenyExceptions()) && isNullOrEmpty(expected.getDenyExceptions())
        && isNullOrEmpty(existing.getDataMaskPolicyItems()) && isNullOrEmpty(expected.getDataMaskPolicyItems())
        && isNullOrEmpty(existing.getRowFilterPolicyItems()) && isNullOrEmpty(expected.getRowFilterPolicyItems())
        && isNullOrEmpty(existing.getConditions()) && isNullOrEmpty(expected.getConditions())
        && isNullOrEmpty(existing.getValiditySchedules()) && isNullOrEmpty(expected.getValiditySchedules())
        && toNormalizedPolicyItems(expected.getPolicyItems())
            .equals(toNormalizedPolicyItems(existing.getPolicyItems()));
  }

  private static boolean isEnabled(RangerBaseModelObject obj) {
    return !Boolean.FALSE.equals(obj.getIsEnabled());
  }

  private static int getEffectivePolicyType(RangerPolicy policy) {
    return policy.getPolicyType() == null ? RangerPolicy.POLICY_TYPE_ACCESS : policy.getPolicyType();
  }

  private static String normalizeZoneName(String zoneName) {
    return zoneName == null ? "" : zoneName;
  }

  private static <T> Set<T> toSet(Collection<T> collection) {
    return collection == null ? Collections.emptySet() : new HashSet<>(collection);
  }

  private static boolean isNullOrEmpty(Collection<?> collection) {
    return collection == null || collection.isEmpty();
  }

  private static boolean hasSameResources(
      Map<String, RangerPolicy.RangerPolicyResource> expected,
      Map<String, RangerPolicy.RangerPolicyResource> existing) {
    Map<String, RangerPolicy.RangerPolicyResource> expectedMap =
        expected == null ? Collections.emptyMap() : expected;
    Map<String, RangerPolicy.RangerPolicyResource> existingMap =
        existing == null ? Collections.emptyMap() : existing;
    if (!expectedMap.keySet().equals(existingMap.keySet())) {
      return false;
    }
    for (Map.Entry<String, RangerPolicy.RangerPolicyResource> entry : expectedMap.entrySet()) {
      RangerPolicy.RangerPolicyResource expectedRes = entry.getValue();
      RangerPolicy.RangerPolicyResource existingRes = existingMap.get(entry.getKey());
      if (expectedRes == null && existingRes == null) {
        continue;
      }
      if (expectedRes == null || existingRes == null) {
        return false;
      }
      if (!toSet(expectedRes.getValues()).equals(toSet(existingRes.getValues()))
          || Boolean.TRUE.equals(expectedRes.getIsExcludes()) != Boolean.TRUE.equals(existingRes.getIsExcludes())
          || Boolean.TRUE.equals(expectedRes.getIsRecursive()) != Boolean.TRUE.equals(existingRes.getIsRecursive())) {
        return false;
      }
    }
    return true;
  }

  private static Set<NormalizedPolicyItem> toNormalizedPolicyItems(List<RangerPolicy.RangerPolicyItem> items) {
    if (isNullOrEmpty(items)) {
      return Collections.emptySet();
    }
    Set<NormalizedPolicyItem> normalized = new HashSet<>(items.size());
    for (RangerPolicy.RangerPolicyItem item : items) {
      normalized.add(new NormalizedPolicyItem(item));
    }
    return normalized;
  }

  /**
   * Order-insensitive, null-normalized representation of a {@link RangerPolicy.RangerPolicyItem}
   * used for semantic policy comparison.
   */
  private static final class NormalizedPolicyItem {
    private final Set<String> users;
    private final Set<String> groups;
    private final Set<String> roles;
    private final Set<RangerPolicy.RangerPolicyItemAccess> accesses;
    private final Set<RangerPolicy.RangerPolicyItemCondition> conditions;
    private final boolean delegateAdmin;

    private NormalizedPolicyItem(RangerPolicy.RangerPolicyItem item) {
      this.users = toSet(item.getUsers());
      this.groups = toSet(item.getGroups());
      this.roles = toSet(item.getRoles());
      this.accesses = normalizeAccesses(item.getAccesses());
      this.conditions = toSet(item.getConditions());
      this.delegateAdmin = Boolean.TRUE.equals(item.getDelegateAdmin());
    }

    private static Set<RangerPolicy.RangerPolicyItemAccess> normalizeAccesses(
        List<RangerPolicy.RangerPolicyItemAccess> accesses) {
      if (isNullOrEmpty(accesses)) {
        return Collections.emptySet();
      }
      Set<RangerPolicy.RangerPolicyItemAccess> normalized = new HashSet<>(accesses.size());
      for (RangerPolicy.RangerPolicyItemAccess access : accesses) {
        if (access != null) {
          normalized.add(new RangerPolicy.RangerPolicyItemAccess(
              access.getType(), !Boolean.FALSE.equals(access.getIsAllowed())));
        }
      }
      return normalized;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      NormalizedPolicyItem that = (NormalizedPolicyItem) o;
      return delegateAdmin == that.delegateAdmin
          && users.equals(that.users)
          && groups.equals(that.groups)
          && roles.equals(that.roles)
          && accesses.equals(that.accesses)
          && conditions.equals(that.conditions);
    }

    @Override
    public int hashCode() {
      return Objects.hash(users, groups, roles, accesses, conditions, delegateAdmin);
    }
  }
}
