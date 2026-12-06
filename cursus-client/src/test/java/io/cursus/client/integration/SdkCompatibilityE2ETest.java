package io.cursus.client.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.cursus.client.admin.AdminClient;
import io.cursus.client.admin.AdminClient.AdminConfig;
import io.cursus.client.admin.AdminClient.TopicDefinitionPatch;
import io.cursus.client.admin.AdminClient.TruncateTopicOptions;
import io.cursus.client.eventstore.CursusEventStore;
import io.cursus.client.eventstore.Event;
import io.cursus.client.eventstore.StreamEvent;
import io.cursus.client.transaction.TransactionalProducer;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "CURSUS_E2E_BROKER", matches = ".+")
class SdkCompatibilityE2ETest {
  private final String broker = System.getenv("CURSUS_E2E_BROKER");

  @Test
  void appendUsesCurrentVersionAndBatchIsAtomic() {
    try (var store = new CursusEventStore(broker, "java-batch-" + UUID.randomUUID(), "batch")) {
      store.createTopic(1);
      Event event = Event.builder().type("Changed").payload("{}").build();
      assertThat(store.appendExpected("order", 0, event).getVersion()).isEqualTo(1);
      store.appendBatch("order", 1, List.of(event, event));
      assertThatThrownBy(
              () ->
                  store.appendBatch(
                      "order",
                      3,
                      List.of(event, Event.builder().type("Invalid").payload("").build())))
          .isInstanceOf(RuntimeException.class);
      assertThat(store.readStream("order").getEvents())
          .extracting(StreamEvent::getVersion)
          .containsExactly(1L, 2L, 3L);
    }
  }

  @Test
  void receiptReplayAndProducerEpochMatchBrokerContract() {
    var admin =
        new AdminClient(new AdminConfig(List.of(broker), 1, 25, 10_000, "none", null, null));
    String topic = "java-instance-" + UUID.randomUUID();
    var definition =
        admin.createTopic(
            topic,
            new TopicDefinitionPatch(1, 1, true, false, null, null, null, null, null, null, null));
    var options = new TruncateTopicOptions(definition.revision(), definition.instanceId());
    assertThat(options.expectedInstance()).isNotBlank();
    var first = admin.truncateTopic(topic, options);
    assertThat(first.replayed()).isFalse();
    var second = admin.truncateTopic(topic, options);
    assertThat(second.replayed()).isTrue();
    assertThat(second.instanceId()).isEqualTo(first.instanceId());
    assertThat(second.revision()).isEqualTo(first.revision());

    try (var producer =
        new TransactionalProducer("java-epoch-" + UUID.randomUUID(), List.of(broker))) {
      producer.beginTransaction();
      long epoch = producer.getEpoch();
      producer.publish(topic, "first");
      producer.commitTransaction();
      producer.beginTransaction();
      assertThat(producer.getEpoch()).isGreaterThan(epoch);
      producer.publish(topic, "second");
      producer.commitTransaction();
    }
  }
}
