import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.kfkproduser.config.KafkaConfig;
import ru.kfkproduser.domain.Person;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

public class AppProduser {
    // создание логера для класса
    private static final Logger logger = LoggerFactory.getLogger(AppProduser.class);
    private static final int MAX_MSG = 200;

    public static void main(String[] args){
        try(KafkaProducer<Long, Person> producer = new KafkaProducer<>(KafkaConfig.getProducerConfig())){

            producer.initTransactions();// инициализация транзакций

            try {
                producer.beginTransaction();


                for (int i = 0; i < MAX_MSG; i++) {
                    Person person = createPerson(i);
                    long timeStamp = System.currentTimeMillis();
                    // Создание объекта сообщения для отправки

                    // Каждое сообщение класса это ProducerRecord
                    ProducerRecord<Long, Person> producerRec = new ProducerRecord<Long, Person>(
                            KafkaConfig.TOPIC,
                            KafkaConfig.PARTITION_NUMBER,
                            timeStamp,
                            person.getId(),
                            person
                    );
                    producer.send(producerRec, new Callback() {
                        // callback запускается когда отправка будет завершена
                        @Override
                        public void onCompletion(RecordMetadata metadata, Exception exception) {
                            if (exception != null) {
                                toLogError(producerRec, exception);
                            } else {
                                toLog(producerRec, metadata);
                            }
                        }
                    });

                }
                producer.commitTransaction();
                logger.info("Все данные успешно переданы");


            } catch (Exception e){
                producer.abortTransaction(); // откат отправки сообщений
                logger.error("Ошибка при отправке сообщений в кафку",e);
            } finally {
                producer.close();// закрытие соединения
            }


        } catch(Exception e) {
            logger.error("Ошибка при отправке сообщений в кафку",e);
            Thread.currentThread().interrupt(); // разрываем соединение
        }

    }

    private static Person createPerson(int i) {
        String currentTime = LocalDateTime.now().format(DateTimeFormatter.ofPattern(("yyyy-MM-dd HH:mm:ss:SSS")));
        return new Person(Long.valueOf(i),
                "FirstName-" +currentTime,
                "LastName "+i,
                BigDecimal.valueOf(Math.random()*10000)
        );
    }

    private static void toLogError(ProducerRecord<Long, Person>  producerRec, Exception error){
        logger.warn("Отправлено: key={}, value={}",
                producerRec.key(),
                producerRec.value(),
                error.getMessage());
    }
    private static void toLog(ProducerRecord<Long, Person>  producerRec, RecordMetadata md) {
        // send возвращает объект Future<RecordMetadata> - это асинхронный вызов
        //  RecordMetadata содержит:
        //0. topic - имя топика
        //1. partition - номер партиции, в которую записано сообщение
        //2. offset - номер позиции в партиции
        //3. timestamp - временная метка
        logger.info("Отправлено: key={}, value={} metadata (topic={}, partition={}, offset={}, timestamp={})",
                producerRec.key(),
                producerRec.value(),
                md.topic(),
                md.partition(),
                md.offset(),
                md.timestamp()
        );
    }
}
