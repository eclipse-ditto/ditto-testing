/*
 * Copyright (c) 2026 Contributors to the Eclipse Foundation
 *
 * See the NOTICE file(s) distributed with this work for additional
 * information regarding copyright ownership.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License 2.0 which is available at
 * http://www.eclipse.org/legal/epl-2.0
 *
 * SPDX-License-Identifier: EPL-2.0
 */
package org.eclipse.ditto.testing.system.things.authorization;

import static org.assertj.core.api.Assertions.assertThat;
import static org.eclipse.ditto.things.api.Permission.READ;
import static org.eclipse.ditto.things.api.Permission.WRITE;

import java.util.Collections;
import java.util.List;
import java.util.UUID;

import org.eclipse.ditto.base.model.common.HttpStatus;
import org.eclipse.ditto.base.model.json.JsonSchemaVersion;
import org.eclipse.ditto.json.JsonArray;
import org.eclipse.ditto.json.JsonFactory;
import org.eclipse.ditto.json.JsonObject;
import org.eclipse.ditto.policies.model.EffectedImports;
import org.eclipse.ditto.policies.model.EffectedPermissions;
import org.eclipse.ditto.policies.model.ImportableType;
import org.eclipse.ditto.policies.model.Label;
import org.eclipse.ditto.policies.model.Permissions;
import org.eclipse.ditto.policies.model.PoliciesModelFactory;
import org.eclipse.ditto.policies.model.Policy;
import org.eclipse.ditto.policies.model.PolicyEntry;
import org.eclipse.ditto.policies.model.PolicyId;
import org.eclipse.ditto.policies.model.Resource;
import org.eclipse.ditto.policies.model.ResourceKey;
import org.eclipse.ditto.policies.model.Subject;
import org.eclipse.ditto.testing.common.IntegrationTest;
import org.eclipse.ditto.testing.common.ResourcePathBuilder;
import org.eclipse.ditto.testing.common.TestConstants;
import org.eclipse.ditto.testing.common.matcher.PutMatcher;
import org.eclipse.ditto.things.model.Thing;
import org.eclipse.ditto.things.model.ThingId;
import org.junit.Before;
import org.junit.Test;

/**
 * Tests that the {@code namespaces} of a policy entry are matched against the namespace of a policy for policy
 * commands, as they are matched against the namespace of a thing for thing commands.
 */
public final class PolicyEntryNamespacesPolicyEnforcementIT extends IntegrationTest {

    private static final String OTHER_NAMESPACE = "com.acme";

    private String policyNamespace;
    private Subject owner;
    private Subject user2;

    @Before
    public void setUp() {
        policyNamespace = serviceEnv.getDefaultNamespaceName();
        owner = serviceEnv.getDefaultTestingContext().getOAuthClient().getDefaultSubject();
        user2 = serviceEnv.getTestingContext2().getOAuthClient().getDefaultSubject();
    }

    @Test
    public void entryForOtherNamespaceGrantsNothingOnPolicy() {
        final PolicyId policyId = randomPolicyId(policyNamespace);
        putPolicy(policyWithUser2Entry(policyId, List.of(OTHER_NAMESPACE), READ, WRITE))
                .expectingHttpStatus(HttpStatus.CREATED)
                .fire();

        getPolicy(policyId)
                .withConfiguredAuth(serviceEnv.getTestingContext2())
                .expectingHttpStatus(HttpStatus.NOT_FOUND)
                .fire();
        putPolicyEntry(policyId, entryOf("ADDED_BY_USER2", user2, List.of(), "policy:", READ, WRITE))
                .withConfiguredAuth(serviceEnv.getTestingContext2())
                .expectingHttpStatus(HttpStatus.NOT_FOUND)
                .fire();
    }

    @Test
    public void entryForNamespaceOfPolicyGrantsOnPolicy() {
        final PolicyId policyId = randomPolicyId(policyNamespace);
        putPolicy(policyWithUser2Entry(policyId, List.of(OTHER_NAMESPACE, policyNamespace), READ))
                .expectingHttpStatus(HttpStatus.CREATED)
                .fire();

        getPolicy(policyId)
                .withConfiguredAuth(serviceEnv.getTestingContext2())
                .expectingHttpStatus(HttpStatus.OK)
                .fire();
    }

    @Test
    public void importedEntryForNamespaceOfSourceGrantsNothingOnImportingPolicyInOtherNamespace() {
        final PolicyId sourceId = randomPolicyId(OTHER_NAMESPACE);
        putPolicy(Policy.newBuilder(sourceId)
                .set(ownerEntry(ImportableType.NEVER))
                .set(entryOf("SHARED", user2, List.of(OTHER_NAMESPACE), "policy:", READ))
                .build())
                .expectingHttpStatus(HttpStatus.CREATED)
                .fire();
        final PolicyId importingId = randomPolicyId(policyNamespace);
        putPolicy(Policy.newBuilder(importingId)
                .set(ownerEntry())
                .setPolicyImport(PoliciesModelFactory.newPolicyImport(sourceId,
                        EffectedImports.newInstance(Collections.emptyList())))
                .build())
                .expectingHttpStatus(HttpStatus.CREATED)
                .fire();

        getPolicy(sourceId)
                .withConfiguredAuth(serviceEnv.getTestingContext2())
                .expectingHttpStatus(HttpStatus.OK)
                .fire();
        getPolicy(importingId)
                .withConfiguredAuth(serviceEnv.getTestingContext2())
                .expectingHttpStatus(HttpStatus.NOT_FOUND)
                .fire();
    }

    @Test
    public void createThingNeedsPolicyReadFromEntryForNamespaceOfPolicy() {
        final PolicyId policyId = randomPolicyId(policyNamespace);
        putPolicy(Policy.newBuilder(policyId)
                .set(ownerEntry())
                .set(PoliciesModelFactory.newPolicyEntry(Label.of("THING_CREATOR"),
                        PoliciesModelFactory.newSubjects(user2),
                        PoliciesModelFactory.newResources(
                                resource("policy:", READ),
                                resource("thing:", READ, WRITE)),
                        List.of(OTHER_NAMESPACE), ImportableType.IMPLICIT, Collections.emptySet()))
                .build())
                .expectingHttpStatus(HttpStatus.CREATED)
                .fire();
        final ThingId thingId = ThingId.of(OTHER_NAMESPACE, UUID.randomUUID().toString());

        putThingAsUser2(thingId, policyId)
                .expectingHttpStatus(HttpStatus.NOT_FOUND)
                .expectingErrorCode("policies:policy.notfound")
                .fire();

        putPolicyEntry(policyId, entryOf("POLICY_READER", user2, List.of(policyNamespace), "policy:", READ))
                .expectingHttpStatus(HttpStatus.CREATED)
                .fire();

        putThingAsUser2(thingId, policyId)
                .expectingHttpStatus(HttpStatus.CREATED)
                .fire();
    }

    @Test
    public void restrictingOnlyAdminEntryToOtherNamespaceIsRejected() {
        final PolicyId policyId = randomPolicyId(policyNamespace);
        putPolicy(Policy.newBuilder(policyId).set(ownerEntry()).build())
                .expectingHttpStatus(HttpStatus.CREATED)
                .fire();

        putPolicyEntryNamespaces(policyId, "OWNER", JsonArray.newBuilder().add(OTHER_NAMESPACE).build())
                .expectingHttpStatus(HttpStatus.FORBIDDEN)
                .expectingErrorCode("policies:entry.modificationinvalid")
                .fire();

        getPolicy(policyId)
                .expectingHttpStatus(HttpStatus.OK)
                .fire();
    }

    @Test
    public void resolvedViewOmitsImportedEntriesOfSourceReadableOnlyThroughEntryForOtherNamespace() {
        final PolicyId sourceId = randomPolicyId(OTHER_NAMESPACE);
        putPolicy(Policy.newBuilder(sourceId)
                .set(ownerEntry(ImportableType.NEVER))
                .set(entryOf("SOURCE_READER", user2, List.of(policyNamespace), ImportableType.NEVER, "policy:",
                        READ))
                .set(entryOf("SECRET", owner, List.of(), "thing:", READ))
                .build())
                .expectingHttpStatus(HttpStatus.CREATED)
                .fire();
        final PolicyId importingId = randomPolicyId(policyNamespace);
        putPolicy(Policy.newBuilder(importingId)
                .set(ownerEntry())
                .set(entryOf("VIEWER", user2, List.of(), "policy:", READ))
                .setPolicyImport(PoliciesModelFactory.newPolicyImport(sourceId,
                        EffectedImports.newInstance(Collections.emptyList())))
                .build())
                .expectingHttpStatus(HttpStatus.CREATED)
                .fire();

        final JsonObject resolved = JsonFactory.newObject(getPolicy(importingId)
                .withParam("policy-view", "resolved")
                .withConfiguredAuth(serviceEnv.getTestingContext2())
                .expectingHttpStatus(HttpStatus.OK)
                .fire()
                .body()
                .asString());

        final JsonObject entries = resolved.getValue("entries").orElseThrow().asObject();
        assertThat(entries.contains("VIEWER")).isTrue();
        assertThat(entries.getKeys()).noneMatch(key -> key.toString().startsWith("imported-"));
    }

    private Policy policyWithUser2Entry(final PolicyId policyId, final List<String> namespaces,
            final String... permissions) {

        return Policy.newBuilder(policyId)
                .set(ownerEntry())
                .set(entryOf("USER2", user2, namespaces, "policy:", permissions))
                .build();
    }

    private PolicyEntry ownerEntry() {
        return ownerEntry(ImportableType.IMPLICIT);
    }

    private PolicyEntry ownerEntry(final ImportableType importableType) {
        return PoliciesModelFactory.newPolicyEntry(Label.of("OWNER"),
                PoliciesModelFactory.newSubjects(owner),
                PoliciesModelFactory.newResources(resource("policy:", READ, WRITE), resource("thing:", READ, WRITE)),
                List.of(), importableType, Collections.emptySet());
    }

    private static PolicyEntry entryOf(final String label, final Subject subject, final List<String> namespaces,
            final String resourceType, final String... permissions) {

        return entryOf(label, subject, namespaces, ImportableType.IMPLICIT, resourceType, permissions);
    }

    private static PolicyEntry entryOf(final String label, final Subject subject, final List<String> namespaces,
            final ImportableType importableType, final String resourceType, final String... permissions) {

        return PoliciesModelFactory.newPolicyEntry(Label.of(label),
                PoliciesModelFactory.newSubjects(subject),
                PoliciesModelFactory.newResources(resource(resourceType, permissions)),
                namespaces, importableType, Collections.emptySet());
    }

    private static Resource resource(final String resourceType, final String... permissions) {
        return Resource.newInstance(ResourceKey.newInstance(resourceType),
                EffectedPermissions.newInstance(PoliciesModelFactory.newPermissions(List.of(permissions)),
                        Permissions.none()));
    }

    private static PolicyId randomPolicyId(final String namespace) {
        return PolicyId.of(namespace, UUID.randomUUID().toString());
    }

    private PutMatcher putThingAsUser2(final ThingId thingId, final PolicyId policyId) {
        return putThing(TestConstants.API_V_2, Thing.newBuilder().setId(thingId).setPolicyId(policyId).build(),
                JsonSchemaVersion.V_2)
                .withConfiguredAuth(serviceEnv.getTestingContext2());
    }

    private static PutMatcher putPolicyEntryNamespaces(final PolicyId policyId, final String label,
            final JsonArray namespaces) {

        final String path = ResourcePathBuilder.forPolicy(policyId).policyEntry(label) + "/namespaces";
        return put(dittoUrl(TestConstants.API_V_2, path), namespaces.toString());
    }

}
