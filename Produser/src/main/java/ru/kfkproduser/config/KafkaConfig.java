package ru.kfkproduser.config;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.LongSerializer;
import ru.kfkproduser.serializer.PersonSerializer;

import java.util.Properties;

public class KafkaConfig {
    public static final String TOPIC = "topic2";
    //Путь все сообщения отправляются в одну партицию
    public static final int PARTITION_NUMBER=0;
    public static final String BOOTSTRAP_SERVERS="localhost:9091,localhost:9092, localhost:9093";
    private KafkaConfig(){}

    //    создаем статический метод возвращающий конфигурацию для продюсера Kafka
    public static Properties getProducerConfig(){
        Properties properties = new Properties();
        // устанавливаем адреса кафка брокеров для подключения
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);

        /* Устанавливаем уровень надежности
         * - At-most-Once - не более одного раза (максимум 1 раз), сообщение может быть потеряно, и повторно обработано не будет.
         *       Продюсер отправляет сообщение и не ждёт подтверждение от брокера
         *       Продюсер: send() -> не ждет ack (пожтверждение) -> возможна потеря данных
         *       Консьюмер: read() -> коммитит offset -> возможны потери при подении
         *       Проблема - высокий риск потери данных
         *       Потери    - Да
         *       Скорость  - высокая
         *       Дубликаты - нет
         *
         * - At-leat-Once - хотя бы один раз (минимум 1 раз). Сообщение гарантированно доставлено, но может быть обработано повторно
         *       Продюсер - ждет подтверждения от всех реплик
         *       Возможны дубликаты сообщений
         *       Потери    - Нет
         *       Скорость - средняя
         *       Дубликаты - да
         *
         * - Exactly-Once - ровно один раз. Гарантировано обработает ровно 1 раз.
         *       Потери    - нет
         *       Скорость - Низкая
         *       Дубликаты - нет
         */
        // Уточняем через acks гарантию доставки.
        //acks = 0 - Продюсер не будет ждать подтверждения брокера
        //acks = 1 - Продюсер будет ждать подтверждения от лидера партиции, но не от всех реплик
        //acks = all- Продюсеру будет ждать от всех партиций, включая реплики
        properties.put(ProducerConfig.ACKS_CONFIG, "all");


        properties.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "none"); // вместо none вы можете указать snappy или gzip

        // Установили класс для сериализации ключей сообщений (String -> byte[])
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, LongSerializer.class.getName());
        // Установили класса сериализации значений
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, PersonSerializer.class.getName());

        /*
         * Различные настройки
         */

        //delivery.timeout.ms - максимальное время ожидания для успешной отправки сообщения
        // по умолчанию 4 минуты
        properties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "300000"); // Увеличили таймаут до 5 мин
        //batch.size - размер пакета, по умолчанию равен 16Кб
        properties.put(ProducerConfig.BATCH_SIZE_CONFIG, 8192); // Для более быстрой отправки
        //linger.ms - Ожидание 10мс для накопления в батч перед отправкой
        properties.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        //max.blocks.ms - максимальное время в течение которого вызовы KafkaProducers.send() будут блокироваться
        // если буфер, в который отправляются записи, полон. По умолчанию 1 минута
        properties.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 120000); // теперь 2 минуты
        // Увеличим задержку между повторными попытками доя 200 мс
        properties.put(ProducerConfig.RECONNECT_BACKOFF_MS_CONFIG, 200);
        // Увеличим максимальный размер запроса до 2МБ
        properties.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, 2097152);

        // Критические настройки для транзакций

        // Включаем идемпотентность - гарантирует, что все сообщения не будут дублироваться
        // при повторных отправках. ОБЯЗАТЕЛЬНОЕ условие для работы транзакций!
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_DOC, "true");
        //properties.put("enable.idempotence", "true");

        // Уникальный ID для идентификации транзакционного продюсера
        // !!! ВАЖНО:
        // - должен быть уникальным для каждого логического продюсера,
        // - позволяет kafka отслеживать состояние транзакций при перезапусках
        // - один transactional.id должен использоваться только одним экземпляром продюзра в момент времени
        properties.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG,"my-transaction-id");
        //properties.put("transactional.id","my-transaction-id");

        return properties;
    }
}
