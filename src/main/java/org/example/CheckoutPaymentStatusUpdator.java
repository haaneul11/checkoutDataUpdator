package org.example;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;


public class CheckoutPaymentStatusUpdator {
    public static void main(String[] args) throws Exception {
        // 기본 환경설정
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(); // 로컬에서 작업하겠다는 의미
        env.enableCheckpointing(5000);  // 5초
        env.setStateBackend(new HashMapStateBackend());
        env.getCheckpointConfig().setCheckpointStorage("file:///tmp/flink-checkpoints");

        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setTopics("payment-result-topic")
                .setGroupId("validation_checker")
                .setDeserializer(KafkaRecordDeserializationSchema.valueOnly(new SimpleStringSchema()))
                .build();

        DataStream<String> paymentResultStream = env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "paymentResultTopic");

        DataStream<PaymentEvent> paymentEventDataStream = paymentResultStream.process(new ProcessFunction<String, PaymentEvent>() {

            private final ObjectMapper objectMapper = new ObjectMapper();

            @Override
            public void processElement(String value, ProcessFunction<String, PaymentEvent>.Context context, Collector<PaymentEvent> out) throws Exception {
                try {
                    PaymentEvent paymentEvent = objectMapper.readValue(value, PaymentEvent.class);
                    out.collect(paymentEvent);
                } catch(Exception e) {
                    System.out.println("exception occured" + e.getMessage());
                }
            }
        });

        paymentEventDataStream.addSink(JdbcSink.sink(
                "UPDATE checkout SET payment_status = ?, update_at = CURRENT_TIMESTAMP WHERE id = ?",
                (ps, paymentEvent) -> {
                    ps.setString(1, paymentEvent.getPaymentStatus());
                    ps.setLong(2, paymentEvent.getCheckoutId());
                },
                new JdbcExecutionOptions.Builder()
                        .withBatchSize(1000)
                        .withBatchIntervalMs(200)
                        .withMaxRetries(3)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withDriverName("com.mysql.cj.jdbc.Driver")
                        .withUrl("jdbc:mysql://localhost:3306/ecommerce")
                        .withUsername("root")
                        .withPassword("qweasd12")
                        .build()
        ));

        env.execute("checkout payment information updater");
    }
}