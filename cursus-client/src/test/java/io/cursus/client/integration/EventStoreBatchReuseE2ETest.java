package io.cursus.client.integration;

import static org.assertj.core.api.Assertions.assertThat;

import io.cursus.client.eventstore.CursusEventStore;
import io.cursus.client.eventstore.Event;
import io.cursus.client.eventstore.StreamEvent;
import io.cursus.client.transaction.TransactionalProducer;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "CURSUS_TXN_LIMIT_TEST_BROKER", matches = ".+")
class EventStoreBatchReuseE2ETest {
  @Test
  void repeatedBatchesLeaveRoomForAnotherProducer() {
    String broker = System.getenv("CURSUS_TXN_LIMIT_TEST_BROKER");
    String topic = "java-batch-limit-" + UUID.randomUUID();
    try (var store = new CursusEventStore(broker, topic, "events");
        var producer =
            new TransactionalProducer("java-other-" + UUID.randomUUID(), List.of(broker))) {
      store.createTopic(1);
      List<String> payloads = new ArrayList<>();
      for (int batch = 0; batch < 9; batch++) {
        if (batch == 8) {
          producer.beginTransaction();
          producer.appendStream(topic, "other", 1, "{}", "Changed", 1, null);
        }
        String first = "{\"id\":" + (batch * 2) + "}";
        String second = "{\"id\":" + (batch * 2 + 1) + "}";
        store.appendBatch(
            "order",
            batch * 2L,
            List.of(
                Event.builder().type("Changed").payload(first).build(),
                Event.builder().type("Changed").payload(second).build()));
        payloads.add(first);
        payloads.add(second);
      }
      producer.commitTransaction();
      List<StreamEvent> events = store.readStream("order").getEvents();
      assertThat(events)
          .extracting(StreamEvent::getVersion)
          .containsExactlyElementsOf(LongStream.rangeClosed(1, 18).boxed().toList());
      assertThat(events).extracting(StreamEvent::getPayload).containsExactlyElementsOf(payloads);
      assertThat(store.readStream("other").getEvents())
          .extracting(StreamEvent::getVersion)
          .containsExactly(1L);
    }
  }
}
