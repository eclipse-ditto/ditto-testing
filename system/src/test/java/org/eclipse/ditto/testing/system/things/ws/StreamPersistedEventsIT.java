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
package org.eclipse.ditto.testing.system.things.ws;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.hamcrest.Matchers.containsString;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.asynchttpclient.proxy.ProxyServer;
import org.eclipse.ditto.base.model.headers.DittoHeaders;
import org.eclipse.ditto.base.model.json.JsonSchemaVersion;
import org.eclipse.ditto.base.model.signals.Signal;
import org.eclipse.ditto.base.model.signals.commands.streaming.RequestFromStreamingSubscription;
import org.eclipse.ditto.base.model.signals.commands.streaming.SubscribeForPersistedEvents;
import org.eclipse.ditto.base.model.signals.events.streaming.StreamingSubscriptionComplete;
import org.eclipse.ditto.base.model.signals.events.streaming.StreamingSubscriptionCreated;
import org.eclipse.ditto.base.model.signals.events.streaming.StreamingSubscriptionFailed;
import org.eclipse.ditto.base.model.signals.events.streaming.StreamingSubscriptionHasNext;
import org.eclipse.ditto.json.JsonObject;
import org.eclipse.ditto.json.JsonPointer;
import org.eclipse.ditto.json.JsonValue;
import org.eclipse.ditto.protocol.ProtocolFactory;
import org.eclipse.ditto.protocol.adapter.DittoProtocolAdapter;
import org.eclipse.ditto.testing.common.IntegrationTest;
import org.eclipse.ditto.testing.common.TestingContext;
import org.eclipse.ditto.testing.common.client.oauth.AuthClient;
import org.eclipse.ditto.testing.common.ws.ThingsWebsocketClient;
import org.eclipse.ditto.things.model.Thing;
import org.eclipse.ditto.things.model.ThingId;
import org.eclipse.ditto.things.model.signals.commands.exceptions.ThingNotAccessibleException;
import org.eclipse.ditto.things.model.signals.events.AttributeModified;
import org.eclipse.ditto.things.model.signals.events.ThingCreated;
import org.eclipse.ditto.things.model.signals.events.ThingEvent;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class StreamPersistedEventsIT extends IntegrationTest {

    private static final Logger LOGGER = LoggerFactory.getLogger(StreamPersistedEventsIT.class);

    private static final int TOTAL_COUNTER_UPDATES = 100;
    private static final DittoProtocolAdapter DITTO_PROTOCOL_ADAPTER = DittoProtocolAdapter.newInstance();
    private static final long LATCH_TIMEOUT_SECONDS = 10;

    /**
     * Historical events are demanded in chunks smaller than the gateway's WebSocket publisher buffer
     * ({@code WS_PUBLISHER_BACKPRESSURE=20} in the docker-compose setup): the gateway drops events which do not fit
     * into that buffer, so demanding all events at once lets events go missing when the client is slower than the
     * stream.
     */
    private static final int DEMAND_CHUNK_SIZE = 10;

    private ThingsWebsocketClient client;
    private ThingsWebsocketClient client2;
    private ThingsWebsocketClient client3;

    private Thing thing;
    private Thing thing2;
    private Thing thing3;

    private static AuthClient clientForDefaultContext;
    private static AuthClient clientForContext2;
    private static AuthClient secondClientForDefaultContext;

    @BeforeClass
    public static void setUpClass() {
        clientForDefaultContext = serviceEnv.getDefaultTestingContext().getOAuthClient();
        final TestingContext testingContext =
                TestingContext.withGeneratedMockClient(serviceEnv.getDefaultTestingContext().getSolution(),
                        TEST_CONFIG);
        secondClientForDefaultContext = testingContext.getOAuthClient();
        clientForContext2 = serviceEnv.getTestingContext2().getOAuthClient();
    }

    @Before
    public void setUp() {
        disableCleanup();
        createTestData();
        createWebsocketClients();
    }

    @After
    public void tearDown() {
        if (client != null) {
            client.disconnect();
        }
        if (client2 != null) {
            client2.disconnect();
        }
        if (client3 != null) {
            client3.disconnect();
        }

        if (thing != null) {
            deleteThing(2, thing.getEntityId().orElseThrow()).fire();
            deletePolicy(thing.getEntityId().orElseThrow()).fire();
        }
        if (thing2 != null) {
            deleteThing(2, thing2.getEntityId().orElseThrow()).fire();
            deletePolicy(thing2.getEntityId().orElseThrow()).fire();
        }
        if (thing3 != null) {
            deleteThing(2, thing3.getEntityId().orElseThrow())
                    .withJWT(clientForContext2.getAccessToken())
                    .fire();
            deletePolicy(thing3.getEntityId().orElseThrow())
                    .withJWT(clientForContext2.getAccessToken())
                    .fire();
        }
    }

    private void createTestData() {
        thing = Thing.newBuilder()
                .setId(ThingId.of(idGenerator().withPrefixedRandomName("001")))
                .setAttribute(JsonPointer.of("counter"), JsonValue.of(0))
                .build();
        thing2 = Thing.newBuilder()
                .setId(ThingId.of(idGenerator().withPrefixedRandomName("002")))
                .setAttribute(JsonPointer.of("counter"), JsonValue.of(0))
                .build();
        thing3 = Thing.newBuilder()
                .setId(ThingId.of(serviceEnv.getTesting2NamespaceName(),
                        "003_" + UUID.randomUUID()))
                .setAttribute(JsonPointer.of("counter"), JsonValue.of(0))
                .build();

        putThing(2, thing, JsonSchemaVersion.V_2)
                .withHeader("If-None-Match", "*")
                .expectingStatusCodeSuccessful()
                .fire();

        putThing(2, thing2, JsonSchemaVersion.V_2)
                .withHeader("If-None-Match", "*")
                .expectingStatusCodeSuccessful()
                .fire();

        // create thing3 in a different solution
        putThing(2, thing3, JsonSchemaVersion.V_2)
                .withHeader("If-None-Match", "*")
                .withJWT(clientForContext2.getAccessToken())
                .expectingStatusCodeSuccessful()
                .fire();

        for (int i = 1; i <= TOTAL_COUNTER_UPDATES; i++) {
            putAttribute(2, thing.getEntityId().orElseThrow(), "counter", String.valueOf(i))
                    .expectingStatusCodeSuccessful()
                    .fire();
            if (i % 2 == 0) {
                putAttribute(2, thing2.getEntityId().orElseThrow(), "counter", String.valueOf(i))
                        .expectingStatusCodeSuccessful()
                        .fire();
            }
            if (i % 10 == 0) {
                putAttribute(2, thing3.getEntityId().orElseThrow(), "counter", String.valueOf(i))
                        .withJWT(clientForContext2.getAccessToken())
                        .expectingStatusCodeSuccessful()
                        .fire();
            }
        }
    }

    private void createWebsocketClients() {
        client = newClient(clientForDefaultContext.getAccessToken(), Collections.emptyMap());
        client2 = newClient(secondClientForDefaultContext.getAccessToken(), Collections.emptyMap());
        client3 = newClient(clientForContext2.getAccessToken(), Collections.emptyMap());
        client.connect("ThingsWebsocketClient1-" + UUID.randomUUID());
        client2.connect("ThingsWebsocketClient2-" + UUID.randomUUID());
        client3.connect("ThingsWebsocketClient3-" + UUID.randomUUID());
    }

    /**
     * Disables the background persistence cleanup on the things service via a piggyback command.
     * This prevents the {@code PersistenceCleanupActor} from deleting journal events that this test relies on.
     * Necessary because {@code CleanupIT} may dynamically enable cleanup with aggressive settings (0d retention)
     * during concurrent test execution.
     * <p>
     * Best-effort: in environments where the devops endpoint is not accessible (e.g., non-Docker deployments),
     * the call is logged and skipped. The per-test data creation still provides resilience against stale data.
     */
    private static void disableCleanup() {
        try {
            final JsonObject modifyConfig = JsonObject.newBuilder()
                    .set("type", "common.commands:modifyConfig")
                    .set(JsonPointer.of("config/enabled"), false)
                    .set(JsonPointer.of("config/quiet-period"), "86400s")
                    .set(JsonPointer.of("config/interval"), "1s")
                    .set(JsonPointer.of("config/last-pid"), "")
                    .build();

            serviceEnv.postPiggy("things", modifyConfig, "/user/thingsRoot/persistenceCleanup")
                    .expectingBody(containsString("common.responses:modifyConfig"))
                    .fire();
        } catch (final Exception e) {
            LOGGER.warn("Could not disable background cleanup via devops piggyback (endpoint may not be accessible): {}",
                    e.getMessage());
        }
    }

    private static ThingsWebsocketClient newClient(final String suiteAuthToken,
            final Map<String, String> additionalHttpHeaders) {
        final ProxyServer proxyServer;
        if (TEST_CONFIG.isHttpProxyEnabled()) {
            proxyServer =
                    new ProxyServer.Builder(TEST_CONFIG.getHttpProxyHost(), TEST_CONFIG.getHttpProxyPort()).build();
        } else {
            proxyServer = null;
        }

        return ThingsWebsocketClient.newInstance(dittoWsUrl(JsonSchemaVersion.V_2.toInt()), suiteAuthToken,
                serviceEnv.getDefaultTestingContext().getBasicAuth(),
                additionalHttpHeaders, proxyServer, ThingsWebsocketClient.AuthMethod.HEADER);
    }

    private static void requestNextChunk(final ThingsWebsocketClient wsClient, final ThingId thingId,
            final String subscriptionId) {
        wsClient.send(RequestFromStreamingSubscription.of(thingId, JsonPointer.empty(), subscriptionId,
                DEMAND_CHUNK_SIZE, DittoHeaders.empty()));
    }

    @Test
    public void subscribeForAllPersistedEvents() throws Exception {

        final String correlationId = UUID.randomUUID().toString();
        final CountDownLatch protocolLatch = new CountDownLatch(2);
        final CountDownLatch nextLatch = new CountDownLatch(1 + TOTAL_COUNTER_UPDATES); // +1 for the created event
        final AtomicReference<String> subscriptionId = new AtomicReference<>();
        final AtomicInteger receivedEvents = new AtomicInteger();
        client.onSignal(event -> {
            LOGGER.info("Got event {}", event);
            if (event instanceof StreamingSubscriptionCreated subscriptionCreated) {
                subscriptionId.set(subscriptionCreated.getSubscriptionId());
                requestNextChunk(client, thing.getEntityId().orElseThrow(), subscriptionCreated.getSubscriptionId());
                protocolLatch.countDown();
            } else if (event instanceof StreamingSubscriptionHasNext subscriptionHasNext) {
                final JsonValue item = subscriptionHasNext.getItem();
                assertThat(item.isObject()).isTrue();

                final Signal<?> historicalSignal = DITTO_PROTOCOL_ADAPTER.fromAdaptable(
                        ProtocolFactory.jsonifiableAdaptableFromJson(item.asObject()));

                assertThat(historicalSignal).isInstanceOf(ThingEvent.class);
                final ThingEvent<?> thingEvent = (ThingEvent<?>) historicalSignal;
                if (thingEvent.getRevision() == 1L) {
                    assertThat(thingEvent).isInstanceOf(ThingCreated.class);
                    final ThingCreated thingCreated = (ThingCreated) thingEvent;
                    assertThat(thingCreated.getThing().getAttributes()).isPresent();
                    assertThat(thingCreated.getThing().getAttributes().orElseThrow().getValue("counter"))
                            .contains(JsonValue.of(0));
                } else {
                    assertThat(thingEvent).isInstanceOf(AttributeModified.class);
                    final AttributeModified attributeModified = (AttributeModified) historicalSignal;
                    assertThat((CharSequence) attributeModified.getAttributePointer())
                            .isEqualTo(JsonPointer.of("counter"));
                    assertThat(attributeModified.getAttributeValue())
                            .isEqualTo(JsonValue.of(thingEvent.getRevision() - 1));
                }
                nextLatch.countDown();
                if (receivedEvents.incrementAndGet() % DEMAND_CHUNK_SIZE == 0) {
                    requestNextChunk(client, thing.getEntityId().orElseThrow(), subscriptionId.get());
                }
            } else if (event instanceof StreamingSubscriptionComplete streamingSubscriptionComplete) {
                assertThat(streamingSubscriptionComplete.getSubscriptionId())
                        .isEqualTo(subscriptionId.get());
                protocolLatch.countDown();
            }
        });

        client.send(SubscribeForPersistedEvents.of(thing.getEntityId().orElseThrow(), JsonPointer.empty(),
                0L,
                null,
                null,
                null,
                null,
                DittoHeaders.newBuilder().correlationId(correlationId).build()
        ));

        assertThat(nextLatch.await(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    public void subscribeForAllPersistedEventsWithFilter() throws Exception {

        final String correlationId = UUID.randomUUID().toString();
        final CountDownLatch protocolLatch = new CountDownLatch(2);
        final int filteredExpectedUpdates = TOTAL_COUNTER_UPDATES / 2;
        final CountDownLatch nextLatch = new CountDownLatch(filteredExpectedUpdates);
        final AtomicReference<String> subscriptionId = new AtomicReference<>();
        final AtomicInteger receivedEvents = new AtomicInteger();
        client.onSignal(event -> {
            LOGGER.info("Got event {}", event);
            if (event instanceof StreamingSubscriptionCreated subscriptionCreated) {
                subscriptionId.set(subscriptionCreated.getSubscriptionId());
                requestNextChunk(client, thing.getEntityId().orElseThrow(), subscriptionCreated.getSubscriptionId());
                protocolLatch.countDown();
            } else if (event instanceof StreamingSubscriptionHasNext subscriptionHasNext) {
                final JsonValue item = subscriptionHasNext.getItem();
                assertThat(item.isObject()).isTrue();

                final Signal<?> historicalSignal = DITTO_PROTOCOL_ADAPTER.fromAdaptable(
                        ProtocolFactory.jsonifiableAdaptableFromJson(item.asObject()));

                assertThat(historicalSignal).isInstanceOf(ThingEvent.class);
                final ThingEvent<?> thingEvent = (ThingEvent<?>) historicalSignal;
                assertThat(thingEvent).isInstanceOf(AttributeModified.class);
                final AttributeModified attributeModified = (AttributeModified) historicalSignal;
                assertThat((CharSequence) attributeModified.getAttributePointer())
                        .isEqualTo(JsonPointer.of("counter"));
                assertThat(attributeModified.getAttributeValue())
                        .isEqualTo(JsonValue.of(thingEvent.getRevision() - 1));
                nextLatch.countDown();
                if (receivedEvents.incrementAndGet() % DEMAND_CHUNK_SIZE == 0) {
                    requestNextChunk(client, thing.getEntityId().orElseThrow(), subscriptionId.get());
                }
            } else if (event instanceof StreamingSubscriptionComplete streamingSubscriptionComplete) {
                assertThat(streamingSubscriptionComplete.getSubscriptionId())
                        .isEqualTo(subscriptionId.get());
                protocolLatch.countDown();
            }
        });

        client.send(SubscribeForPersistedEvents.of(thing.getEntityId().orElseThrow(), JsonPointer.empty(),
                0L,
                null,
                null,
                null,
                "ge(attributes/counter," + filteredExpectedUpdates + ")",
                DittoHeaders.newBuilder().correlationId(correlationId).build()
        ));

        assertThat(nextLatch.await(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    public void subscribeForPersistedEventsInRevisionRange() throws Exception {

        final String correlationId = UUID.randomUUID().toString();
        final CountDownLatch protocolLatch = new CountDownLatch(2);
        final CountDownLatch nextLatch = new CountDownLatch(4);
        final AtomicReference<String> subscriptionId = new AtomicReference<>();
        client.onSignal(event -> {
            LOGGER.info("Got event {}", event);
            if (event instanceof StreamingSubscriptionCreated subscriptionCreated) {
                subscriptionId.set(subscriptionCreated.getSubscriptionId());
                client.send(RequestFromStreamingSubscription.of(
                        thing2.getEntityId().orElseThrow(),
                        JsonPointer.empty(),
                        subscriptionCreated.getSubscriptionId(),
                        10L,
                        DittoHeaders.empty()
                ));
                protocolLatch.countDown();
            } else if (event instanceof StreamingSubscriptionHasNext subscriptionHasNext) {
                final JsonValue item = subscriptionHasNext.getItem();
                assertThat(item.isObject()).isTrue();

                final Signal<?> historicalSignal = DITTO_PROTOCOL_ADAPTER.fromAdaptable(
                        ProtocolFactory.jsonifiableAdaptableFromJson(item.asObject()));

                assertThat(historicalSignal).isInstanceOf(ThingEvent.class);
                final ThingEvent<?> thingEvent = (ThingEvent<?>) historicalSignal;

                assertThat(thingEvent).isInstanceOf(AttributeModified.class);
                final AttributeModified attributeModified = (AttributeModified) historicalSignal;
                assertThat((CharSequence) attributeModified.getAttributePointer())
                        .isEqualTo(JsonPointer.of("counter"));
                assertThat(attributeModified.getAttributeValue())
                        .isIn(List.of(
                                JsonValue.of(8),
                                JsonValue.of(10),
                                // JsonValue.of(12), // shall be excluded via "filter"
                                JsonValue.of(14),
                                JsonValue.of(16)
                        ));

                nextLatch.countDown();
            } else if (event instanceof StreamingSubscriptionComplete streamingSubscriptionComplete) {
                assertThat(streamingSubscriptionComplete.getSubscriptionId())
                        .isEqualTo(subscriptionId.get());
                protocolLatch.countDown();
            }
        });

        client.send(SubscribeForPersistedEvents.of(thing2.getEntityId().orElseThrow(), JsonPointer.empty(),
                5L,
                9L,
                null,
                null,
                "ne(attributes/counter,12)", // we don't like twelves
                DittoHeaders.newBuilder().correlationId(correlationId).build()
        ));

        assertThat(protocolLatch.await(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
        assertThat(nextLatch.await(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    public void subscribeForPersistedEventsInTimestampRange() throws Exception {

        final Instant startTs = Instant.now(); // at this point, all the test data was already created

        final String correlationId = UUID.randomUUID().toString();
        final CountDownLatch protocolLatch = new CountDownLatch(2);
        final CountDownLatch nextLatch = new CountDownLatch(1 + TOTAL_COUNTER_UPDATES / 10); // modulo 10
        final AtomicReference<String> subscriptionId = new AtomicReference<>();
        client3.onSignal(event -> {
            LOGGER.info("Got event {}", event);
            if (event instanceof StreamingSubscriptionCreated subscriptionCreated) {
                subscriptionId.set(subscriptionCreated.getSubscriptionId());
                client3.send(RequestFromStreamingSubscription.of(
                        thing3.getEntityId().orElseThrow(),
                        JsonPointer.empty(),
                        subscriptionCreated.getSubscriptionId(),
                        100L,
                        DittoHeaders.empty()
                ));
                protocolLatch.countDown();
            } else if (event instanceof StreamingSubscriptionHasNext subscriptionHasNext) {
                final JsonValue item = subscriptionHasNext.getItem();
                assertThat(item.isObject()).isTrue();

                final Signal<?> historicalSignal = DITTO_PROTOCOL_ADAPTER.fromAdaptable(
                        ProtocolFactory.jsonifiableAdaptableFromJson(item.asObject()));

                assertThat(historicalSignal).isInstanceOf(ThingEvent.class);
                final ThingEvent<?> thingEvent = (ThingEvent<?>) historicalSignal;
                if (thingEvent.getRevision() == 1L) {
                    assertThat(thingEvent).isInstanceOf(ThingCreated.class);
                    final ThingCreated thingCreated = (ThingCreated) thingEvent;
                    assertThat(thingCreated.getThing().getAttributes()).isPresent();
                    assertThat(thingCreated.getThing().getAttributes().orElseThrow().getValue("counter"))
                            .contains(JsonValue.of(0));
                } else {
                    assertThat(thingEvent).isInstanceOf(AttributeModified.class);
                    final AttributeModified attributeModified = (AttributeModified) historicalSignal;
                    assertThat((CharSequence) attributeModified.getAttributePointer())
                            .isEqualTo(JsonPointer.of("counter"));
                    assertThat(attributeModified.getAttributeValue())
                            .isIn(List.of(
                                    JsonValue.of(10),
                                    JsonValue.of(20),
                                    JsonValue.of(30),
                                    JsonValue.of(40),
                                    JsonValue.of(50),
                                    JsonValue.of(60),
                                    JsonValue.of(70),
                                    JsonValue.of(80),
                                    JsonValue.of(90),
                                    JsonValue.of(100)
                            ));
                }

                nextLatch.countDown();
            } else if (event instanceof StreamingSubscriptionComplete streamingSubscriptionComplete) {
                assertThat(streamingSubscriptionComplete.getSubscriptionId())
                        .isEqualTo(subscriptionId.get());
                protocolLatch.countDown();
            }
        });

        client3.send(SubscribeForPersistedEvents.of(thing3.getEntityId().orElseThrow(), JsonPointer.empty(),
                startTs.minus(5, ChronoUnit.MINUTES),
                startTs,
                null,
                DittoHeaders.newBuilder().correlationId(correlationId).build()
        ));

        assertThat(protocolLatch.await(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
        assertThat(nextLatch.await(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    public void subscribeForPersistedEventsWithoutPermission() throws Exception {

        final String correlationId = UUID.randomUUID().toString();
        final CountDownLatch protocolLatch = new CountDownLatch(1);
        final CountDownLatch errorLatch = new CountDownLatch(1);
        client.onSignal(event -> {
            LOGGER.info("Got event {}", event);
            if (event instanceof StreamingSubscriptionCreated subscriptionCreated) {
                client.send(RequestFromStreamingSubscription.of(
                        thing3.getEntityId().orElseThrow(),
                        JsonPointer.empty(),
                        subscriptionCreated.getSubscriptionId(),
                        1L,
                        DittoHeaders.empty()
                ));
                protocolLatch.countDown();
            } else if (event instanceof StreamingSubscriptionHasNext) {
                fail("Accessing persisted events of thing without permission must not be possible");
            } else if (event instanceof StreamingSubscriptionFailed subscriptionFailed) {
                assertThat((CharSequence) subscriptionFailed.getEntityId())
                        .contains(thing3.getEntityId().orElseThrow());
                assertThat(subscriptionFailed.getError())
                        .isInstanceOf(ThingNotAccessibleException.class);
                errorLatch.countDown();
            } else if (event instanceof StreamingSubscriptionComplete) {
                fail("Completion after failure must not longer be sent");
            }
        });

        client.send(SubscribeForPersistedEvents.of(thing3.getEntityId().orElseThrow(), JsonPointer.empty(),
                0L,
                null,
                null,
                null,
                null,
                DittoHeaders.newBuilder().correlationId(correlationId).build()
        ));

        assertThat(protocolLatch.await(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
        assertThat(errorLatch.await(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    public void requestSubscriptionOfOtherClient() throws Exception {

        final CountDownLatch latch = new CountDownLatch(1);
        client2.onSignal(event -> {
            LOGGER.info("Got event {}", event);
            if (event instanceof StreamingSubscriptionFailed fail) {
                assertThat(fail.getError().getErrorCode()).isEqualTo("streaming.subscription.not.found");
                latch.countDown();
            }
        });

        client.onSignal(event -> {
            LOGGER.info("Got event {}", event);
            if (event instanceof StreamingSubscriptionCreated subscriptionCreated) {
                client2.send(RequestFromStreamingSubscription.of(
                        thing.getEntityId().orElseThrow(),
                        JsonPointer.empty(),
                        subscriptionCreated.getSubscriptionId(),
                        1L,
                        DittoHeaders.empty()
                ));
            }
        });

        client.send(SubscribeForPersistedEvents.of(thing.getEntityId().orElseThrow(), JsonPointer.empty(),
                0L,
                null,
                null,
                null,
                null,
                DittoHeaders.empty()
        ));

        assertThat(latch.await(LATCH_TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
    }

}
