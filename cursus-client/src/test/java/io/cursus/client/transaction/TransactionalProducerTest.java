package io.cursus.client.transaction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.cursus.client.exception.CursusConnectionException;
import io.cursus.client.protocol.BrokerCommandClient;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

class TransactionalProducerTest {
  private static final String TX = "transactional_id=tx";
  private static final String EPOCH_ONE = TX + " producerId=p epoch=1";
  private static final String EPOCH_TWO = TX + " producerId=p epoch=2";
  private static final String INIT = "INIT_PRODUCER_ID " + TX;
  private static final String BEGIN = "BEGIN_TXN ";
  private static final String END = "END_TXN ";

  @Test
  void resolvesLostCommitBeforeRenewingTheEpoch() {
    String commit = END + EPOCH_ONE + " result=commit";
    var broker = new RecordingBroker(command -> command.equals(commit));
    var producer = new TransactionalProducer("tx", broker);
    producer.beginTransaction();
    assertThatThrownBy(producer::commitTransaction).isInstanceOf(CursusConnectionException.class);
    assertThatThrownBy(producer::abortTransaction).isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(producer::initProducerId).isInstanceOf(IllegalStateException.class);

    producer.beginTransaction();
    assertThat(broker.commands)
        .containsExactly(INIT, BEGIN + EPOCH_ONE, commit, commit, INIT, BEGIN + EPOCH_TWO);
  }

  @Test
  void resolvesLostBeginWithoutStagingRecordsOrFencingTheSession() {
    String begin = BEGIN + EPOCH_ONE;
    var broker = new RecordingBroker(command -> command.equals(begin));
    var producer = new TransactionalProducer("tx", broker);
    assertThatThrownBy(producer::beginTransaction).isInstanceOf(CursusConnectionException.class);
    assertThatThrownBy(() -> producer.publish("out", "record"))
        .isInstanceOf(IllegalStateException.class);

    producer.beginTransaction();
    assertThat(broker.commands)
        .containsExactly(INIT, begin, END + EPOCH_ONE + " result=abort", INIT, BEGIN + EPOCH_TWO);
  }

  private static final class RecordingBroker extends BrokerCommandClient {
    private final List<String> commands = new ArrayList<>();
    private final Function<String, Boolean> failOnce;
    private boolean failed;
    private int epoch;

    RecordingBroker(Function<String, Boolean> failOnce) {
      super(List.of("broker:9000"), 1000, 0, 0);
      this.failOnce = failOnce;
    }

    @Override
    public String sendTransaction(String transactionalId, String command) {
      commands.add(command);
      if (!failed && failOnce.apply(command)) {
        failed = true;
        throw new CursusConnectionException("acknowledgement lost");
      }
      if (command.equals(INIT)) {
        return "OK " + TX + " producerId=p epoch=" + ++epoch;
      }
      return "OK";
    }
  }
}
