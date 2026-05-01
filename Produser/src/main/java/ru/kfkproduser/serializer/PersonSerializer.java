package ru.kfkproduser.serializer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Serializer;
import ru.kfkproduser.domain.Person;

import java.util.Map;

public class PersonSerializer implements Serializer<Person> {

    private final ObjectMapper mapper =new ObjectMapper();

    /**
     * Configure this serializer
     * @param configs - ассоциативный массив, который заполняем из Properties продюсера
     * @param isKey - true если это ключ, false для значений
     */
    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        Serializer.super.configure(configs, isKey);
    }

    /**
     * Это главный метод сериализации, он вызывается для каждого сообщения перед отправкой в брокер
     * он преобразует Person объект в байты
     * @param topic topic associated with data
     * @param data typed data
     * @return
     */
    @Override
    public byte[] serialize(String topic, Person data) {
        // в методе ниже кодируем Person в JSON, а JSON преобразуем в байтовый массив
        try {
            return mapper.writeValueAsBytes(data);
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public byte[] serialize(String topic, Headers headers, Person data) {
        try {
            return mapper.writeValueAsBytes(data);
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void close() {
        // Если пустая реализация, то Objectmapper не требует явного закрытия
        //Serializer.super.close();
    }
}
