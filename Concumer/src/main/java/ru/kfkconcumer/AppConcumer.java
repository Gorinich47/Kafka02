package ru.kfkconcumer;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.kfkconcumer.config.KafkaConfig;
import ru.kfkconcumer.domain.Person;

import java.time.Duration;
import java.util.Collections;

public class AppConcumer {
    private static final Logger logger = LoggerFactory.getLogger(AppConcumer.class);
    private static final Duration DURATION_10_MILLISECONDS = Duration.ofMillis(10);

    public static void main(String[] args) {
        KafkaConsumer<Long, Person> consumer = new KafkaConsumer<Long, Person>(KafkaConfig.getConsumerConfig());
        try(consumer){
            // Подписались на топик из конфиг файла
            consumer.subscribe(Collections.singletonList(KafkaConfig.TOPIC));
            while (true){
                // Опрашиваем Кафку о наличии новых сообщений
                ConsumerRecords<Long, Person> consumerRecords = consumer.poll(DURATION_10_MILLISECONDS);
                // Итерации по всем полученным сообщениям в текущем пакете
                toLog(consumerRecords);
            }
        }
    }

    private static void toLog(ConsumerRecords<Long, Person> consumerRecords){
        for (var record :  consumerRecords ) {
            logger.info("Получено сообщение key={} value={}, topic={}, partition={}, offset={}",
                    record.key(),
                    record.value(),
                    record.topic(),
                    record.partition(),
                    record.offset()
            );
        }
    }
}
