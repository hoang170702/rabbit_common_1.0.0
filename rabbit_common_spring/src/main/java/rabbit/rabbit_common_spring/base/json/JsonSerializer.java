package rabbit.rabbit_common_spring.base.json;

import com.fasterxml.jackson.core.JsonEncoding;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import rabbit.rabbit_common_spring.base.model.MQMessage;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;

public class JsonSerializer {
    private static final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .findAndRegisterModules()
            .configure(SerializationFeature.FAIL_ON_EMPTY_BEANS, false);

    public static String toJson(Object obj) {
        if (obj == null) return "null";
        try (ByteArrayOutputStream out = new ByteArrayOutputStream();
             JsonGenerator generator = mapper.getFactory().createGenerator(out, JsonEncoding.UTF8)) {
            mapper.writeValue(generator, obj);
            return out.toString(StandardCharsets.UTF_8);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public static <T> byte[] toJsonBytes(T obj) {
        if (obj == null) return new byte[0];
        try (ByteArrayOutputStream out = new ByteArrayOutputStream();
             JsonGenerator generator = mapper.getFactory().createGenerator(out, JsonEncoding.UTF8)) {
            mapper.writeValue(generator, obj);
            generator.flush();
            return out.toByteArray();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public static <T> T fromJson(String json, Class<T> clazz) {
        if (json == null || json.isEmpty()) return null;
        try (JsonParser parser = mapper.getFactory().createParser(json)) {
            return mapper.readValue(parser, clazz);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public static <T> T fromJsonBytes(byte[] data, Class<T> clazz) {
        if (data == null || data.length == 0) return null;
        try (JsonParser parser = mapper.getFactory().createParser(data)) {
            return mapper.readValue(parser, clazz);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public static <T> void streamArray(String json, Class<T> clazz, java.util.function.Consumer<T> consumer) {
        try (JsonParser parser = mapper.getFactory().createParser(json)) {
            if (parser.nextToken() != JsonToken.START_ARRAY)
                throw new IllegalStateException("JSON không phải là array");

            while (parser.nextToken() != JsonToken.END_ARRAY) {
                T obj = mapper.readValue(parser, clazz);
                consumer.accept(obj);
            }
        } catch (Exception e) {
            throw new RuntimeException("Lỗi khi stream JSON array", e);
        }
    }

    public static <T> MQMessage<T> toMQMessage(byte[] bytes, Class<T> payloadClass) {
        try {
            var type = mapper.getTypeFactory()
                    .constructParametricType(MQMessage.class, payloadClass);

            return mapper.readValue(bytes, type);
        } catch (Exception e) {
            throw new RuntimeException("Deserialize MQMessage failed", e);
        }
    }
}
