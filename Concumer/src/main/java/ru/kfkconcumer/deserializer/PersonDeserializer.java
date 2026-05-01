package ru.kfkconcumer.deserializer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;
import ru.kfkconcumer.domain.Person;

import java.io.IOException;
import java.util.Map;

public class PersonDeserializer implements Deserializer<Person> {

    private final ObjectMapper mapper =new ObjectMapper();

    /**
     * Configure this serializer
     * @param configs - ассоциативный массив, который заполняем из Properties продюсера
     * @param isKey - true если это ключ, false для значений
     */
    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        Deserializer.super.configure(configs, isKey);
    }

    /**
     * Это главный метод десериализации, он вызывается для каждого сообщения перед получением из брокера
     * он преобразует байты в объект Person
     * @param topic topic associated with data
     * @param data тип byte[]
     * @return Person
     */
    @Override
    public Person deserialize(String topic, byte[] data) {
        // в методе ниже кодируем байтовый массив в JSON, а JSON преобразуем в Person
        if (data==null|| data.length ==0){
            return null;
        }
        try {
            return mapper.readValue(data, Person.class);
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public Person deserialize(String topic, Headers headers,  byte[] data) {
        if (data==null|| data.length ==0){
            return null;
        }
        try {
            return mapper.readValue(data, Person.class);
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void close() {
        // Если пустая реализация, то Objectmapper не требует явного закрытия
        Deserializer.super.close();
    }
}
