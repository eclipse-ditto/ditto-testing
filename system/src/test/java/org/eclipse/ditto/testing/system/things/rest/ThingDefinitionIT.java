/*
 * Copyright (c) 2023 Contributors to the Eclipse Foundation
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
package org.eclipse.ditto.testing.system.things.rest;

import org.eclipse.ditto.base.model.common.HttpStatus;
import org.eclipse.ditto.base.model.json.JsonSchemaVersion;
import org.eclipse.ditto.json.JsonFactory;
import org.eclipse.ditto.json.JsonObject;
import org.eclipse.ditto.json.JsonPointer;
import org.eclipse.ditto.json.JsonValue;
import org.eclipse.ditto.testing.common.IntegrationTest;
import org.eclipse.ditto.testing.common.TestConstants;
import org.eclipse.ditto.things.model.ThingDefinition;
import org.eclipse.ditto.things.model.ThingId;
import org.eclipse.ditto.things.model.ThingsModelFactory;
import org.junit.Test;

/**
 * Integration test for the Thing Definition REST API.
 */
public final class ThingDefinitionIT extends IntegrationTest {

    private static final String MODELS = "https://eclipse-ditto.github.io/ditto-examples/wot/models/";
    private static final String FLOOR_LAMP_MODEL = MODELS + "floor-lamp-1.0.0.tm.jsonld";
    private static final String DIMMABLE_COLORED_LAMP_MODEL = MODELS + "dimmable-colored-lamp-1.0.0.tm.jsonld";
    private static final String DELETING_DEFINITION = "Deleting the Thing's <definition> is not allowed";

    private static void executePutGetAndDeleteDefinition(final int apiVersion) {
        final String thingId = prepareThing(apiVersion);

        final ThingDefinition definition = ThingsModelFactory.newDefinition("org.eclipse.ditto:awesomeness:42.0");
        final JsonValue definitionJson = JsonValue.of(definition.toString());

        getDefinition(apiVersion, thingId)
                .expectingHttpStatus(HttpStatus.NOT_FOUND)
                .fire();

        putDefinition(apiVersion, thingId, definitionJson.toString())
                .expectingHttpStatus(HttpStatus.CREATED)
                .fire();

        getDefinition(apiVersion, thingId)
                .expectingBody(contains(definitionJson))
                .expectingHttpStatus(HttpStatus.OK)
                .fire();

        deleteDefinition(apiVersion, thingId)
                .expectingHttpStatus(HttpStatus.NO_CONTENT)
                .fire();

        getDefinition(apiVersion, thingId)
                .expectingHttpStatus(HttpStatus.NOT_FOUND)
                .fire();
    }

    private static void executePutInvalidDefinition(final int apiVersion) {
        final String thingId = prepareThing(apiVersion);

        putInvalidDefinition(apiVersion, thingId, "[]"); // ThingDefinition requires at least 1 identifier
        putInvalidDefinition(apiVersion, thingId, "[\"org.eclipse.ditto:wontwork\"]"); // invalid identifier
    }

    private static void executePutInvalidDefinitionSpecialChars(final int apiVersion) {
        final String thingId = prepareThing(apiVersion);

        putInvalidDefinition(apiVersion, thingId, "[\"org.eclipse.ditto:foo,bar:42:21\"]"); // no , allowed
        putInvalidDefinition(apiVersion, thingId, "[\"org.eclipse.ditto:foo.bar:42.1/3\"]"); // no / allowed
        putInvalidDefinition(apiVersion, thingId, "[\"org.eclipse.ditto::foo.bar:0\"]"); // no : allowed
        putInvalidDefinition(apiVersion, thingId, "[\"org#eclipse#ditto:foo.bar:1.0.0\"]"); // no # allowed
    }

    private static void putInvalidDefinition(final int apiVersion,
            final CharSequence thingId,
            final String definitionJson) {

        putDefinition(apiVersion, thingId, definitionJson) // no # allowed
                .expectingHttpStatus(HttpStatus.BAD_REQUEST)
                .fire();
    }

    private static String prepareThing(final int apiVersion) {
        final String location = postThing(apiVersion)
                .expectingHttpStatus(HttpStatus.CREATED)
                .fire()
                .header("Location");

        final String thingId = parseIdFromLocation(location);

        return thingId;
    }

    @Test
    public void putGetAndDeleteDefinitionApiV2() {
        executePutGetAndDeleteDefinition(TestConstants.API_V_2);
    }

    @Test
    public void putInvalidDefinitionApiV2() {
        executePutInvalidDefinition(TestConstants.API_V_2);
    }

    @Test
    public void putInvalidDefinitionSpecialCharsApiV2() {
        executePutInvalidDefinitionSpecialChars(TestConstants.API_V_2);
    }

    @Test
    public void mergeChangingTheModelDefinitionValidatesTheThingAgainstTheNewModel() {
        final ThingId thingId = prepareThingWithModelDefinition(FLOOR_LAMP_MODEL);

        patchThing(thingId, JsonPointer.of("definition"), JsonValue.of(DIMMABLE_COLORED_LAMP_MODEL))
                .expectingHttpStatus(HttpStatus.BAD_REQUEST)
                .fire();

        expectDefinition(thingId, FLOOR_LAMP_MODEL);
    }

    @Test
    public void putThingWithAnotherModelDefinitionValidatesItAgainstTheNewModel() {
        final ThingId thingId = prepareThingWithModelDefinition(FLOOR_LAMP_MODEL);

        putThing(TestConstants.API_V_2, retrieveThing(thingId).setValue("definition", DIMMABLE_COLORED_LAMP_MODEL),
                JsonSchemaVersion.V_2)
                .expectingHttpStatus(HttpStatus.BAD_REQUEST)
                .fire();

        expectDefinition(thingId, FLOOR_LAMP_MODEL);
    }

    @Test
    public void deletingAModelDefinitionIsRejected() {
        final ThingId thingId = prepareThingWithModelDefinition(FLOOR_LAMP_MODEL);

        deleteDefinition(TestConstants.API_V_2, thingId)
                .expectingHttpStatus(HttpStatus.BAD_REQUEST)
                .expectingBody(containsCharSequence(DELETING_DEFINITION))
                .fire();
        patchThing(thingId, JsonPointer.of("definition"), JsonFactory.nullLiteral())
                .expectingHttpStatus(HttpStatus.BAD_REQUEST)
                .expectingBody(containsCharSequence(DELETING_DEFINITION))
                .fire();
        putThing(TestConstants.API_V_2, retrieveThing(thingId).remove("definition"), JsonSchemaVersion.V_2)
                .expectingHttpStatus(HttpStatus.BAD_REQUEST)
                .expectingBody(containsCharSequence(DELETING_DEFINITION))
                .fire();
        putThing(TestConstants.API_V_2, retrieveThing(thingId).setValue("definition", JsonFactory.nullLiteral()),
                JsonSchemaVersion.V_2)
                .expectingHttpStatus(HttpStatus.BAD_REQUEST)
                .expectingBody(containsCharSequence(DELETING_DEFINITION))
                .fire();

        expectDefinition(thingId, FLOOR_LAMP_MODEL);
    }

    @Test
    public void putModelDefinitionOnAThingWithoutDefinition() {
        final ThingId thingId = ThingId.of(idGenerator().withRandomName());
        putThing(TestConstants.API_V_2, retrieveThing(prepareThingWithModelDefinition(FLOOR_LAMP_MODEL))
                .remove("definition")
                .remove("policyId")
                .setValue("thingId", thingId.toString()), JsonSchemaVersion.V_2)
                .expectingHttpStatus(HttpStatus.CREATED)
                .fire();

        putDefinition(TestConstants.API_V_2, thingId, JsonValue.of(FLOOR_LAMP_MODEL).toString())
                .expectingHttpStatus(HttpStatus.CREATED)
                .fire();

        expectDefinition(thingId, FLOOR_LAMP_MODEL);
    }

    private static ThingId prepareThingWithModelDefinition(final String definition) {
        final ThingId thingId = ThingId.of(idGenerator().withRandomName());
        putThing(TestConstants.API_V_2, JsonFactory.newObjectBuilder()
                .set("thingId", thingId.toString())
                .set("definition", definition)
                .build(), JsonSchemaVersion.V_2)
                .expectingHttpStatus(HttpStatus.CREATED)
                .fire();
        return thingId;
    }

    private static JsonObject retrieveThing(final ThingId thingId) {
        return JsonFactory.newObject(getThing(TestConstants.API_V_2, thingId)
                .expectingHttpStatus(HttpStatus.OK)
                .fire()
                .asString());
    }

    private static void expectDefinition(final ThingId thingId, final String definition) {
        getDefinition(TestConstants.API_V_2, thingId)
                .expectingBody(contains(JsonValue.of(definition)))
                .expectingHttpStatus(HttpStatus.OK)
                .fire();
    }

}
