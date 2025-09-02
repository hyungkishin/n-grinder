import net.grinder.script.GTest
import net.grinder.script.Grinder
import net.grinder.scriptengine.groovy.junit.GrinderRunner
import net.grinder.scriptengine.groovy.junit.annotation.BeforeProcess
import net.grinder.scriptengine.groovy.junit.annotation.BeforeThread
import org.junit.Before
import org.junit.Test
import org.junit.After
import org.junit.runner.RunWith

import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.Producer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import org.apache.kafka.common.serialization.ByteArraySerializer

import java.util.Properties
import java.util.Random

@RunWith(GrinderRunner)
class KafkaProducerLoadTest {

    public static GTest gTest
    public static Properties kafkaProps
    private static Producer<String, byte[]> sharedProducer

    private Random rnd

    @BeforeProcess
    public static void beforeProcess() {
        gTest = new GTest(1, "Kafka Producer Load Test")

        kafkaProps = new Properties()
        kafkaProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "host.docker.internal:9094")
        kafkaProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName())
        kafkaProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName())
        kafkaProps.put(ProducerConfig.ACKS_CONFIG, "all")
        kafkaProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
        kafkaProps.put(ProducerConfig.LINGER_MS_CONFIG, "5")
        kafkaProps.put(ProducerConfig.BATCH_SIZE_CONFIG, Integer.toString(64 * 1024))
        kafkaProps.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4")

        sharedProducer = new KafkaProducer<>(kafkaProps)

        // JVM 종료 시 안전하게 닫기
        Runtime.runtime.addShutdownHook(new Thread({
            sharedProducer.flush()
            sharedProducer.close()
            Grinder.grinder.logger.info("ShutdownHook - Kafka Producer closed")
        }))

        Grinder.grinder.logger.info("beforeProcess - Kafka Producer created")
    }

    @BeforeThread
    public void beforeThread() {
        rnd = new Random()
        gTest.record(this, "sendMessage")
        Grinder.grinder.logger.info("beforeThread - ready thread={}", Thread.currentThread().getId())
    }

    public void sendMessage() {
        String topic = "transfer.events.v1"
        String key = "k-" + rnd.nextInt(100_000)
        byte[] value = ("{\"ts\":" + System.currentTimeMillis() +
                       ",\"threadId\":" + Thread.currentThread().getId() +
                       ",\"random\":" + rnd.nextInt(1000) + "}").getBytes("UTF-8")

        sharedProducer.send(new ProducerRecord<>(topic, key, value))
        Grinder.grinder.logger.debug("Message sent topic={}, key={}", topic, key)
    }

    @Test
    public void test() {
        sendMessage()
    }
}

