package ru.cu;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TransferStreamsAppTest {
    @Test
    void duplicatesUseProducerTimeAndDoNotRefreshTheWindow() {
        var config = new TransferStreamsApp.Config("localhost:9092", "input", "test", "exactly_once");
        var strings = Serdes.String();
        try (var driver = new TopologyTestDriver(TransferStreamsApp.buildTopology(config),
                TransferStreamsApp.streamsProperties(config))) {
            var input = driver.createInputTopic("input", strings.serializer(), strings.serializer());
            var ledger = driver.createOutputTopic("test.ledger", strings.deserializer(), strings.deserializer());
            var balances = driver.createOutputTopic("test.balances", strings.deserializer(), strings.deserializer());
            var duplicates = driver.createOutputTopic("test.duplicates", strings.deserializer(), strings.deserializer());

            var transfer = KeyValue.pair("tx-00001", "cash a001 21");
            input.pipeInput(transfer.key, transfer.value, 0L);
            driver.advanceWallClockTime(Duration.ofMinutes(5));
            input.pipeInput(transfer.key, transfer.value, 30_000L);
            input.pipeInput(transfer.key, transfer.value, 60_000L);
            assertEquals(List.of(transfer, transfer), duplicates.readKeyValuesToList());
            assertEquals(List.of(KeyValue.pair("cash", "tx-00001 -21"), KeyValue.pair("a001", "tx-00001 +21")),
                    ledger.readKeyValuesToList());
            assertEquals(List.of(KeyValue.pair("cash", "-21"), KeyValue.pair("a001", "21")),
                    balances.readKeyValuesToList());

            input.pipeInput(transfer.key, transfer.value, 60_001L);
            input.pipeInput("tx-00002", "a001 a002 50", 60_001L);
            assertTrue(duplicates.isEmpty());
            assertEquals(List.of(KeyValue.pair("cash", "-42"), KeyValue.pair("a001", "42"),
                    KeyValue.pair("a001", "-8"), KeyValue.pair("a002", "50")), balances.readKeyValuesToList());
        }
    }
}
