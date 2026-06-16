package rabbit.rabbit_common_spring.base.publisher;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.MessageProperties;
import ecom.log.utils.LoggerUtils;
import rabbit.rabbit_common_spring.base.config.RabbitConnectionManager;
import rabbit.rabbit_common_spring.base.json.JsonSerializer;
import rabbit.rabbit_common_spring.base.model.MQMessage;

public class DirectPublisher {
    private final String exchangeName;
    private final Class<?> clazz = DirectPublisher.class;

    public DirectPublisher(String exchangeName) {
        this.exchangeName = exchangeName;
    }

    public <T> void publish(String routingKey, T payload) {
        publish(null, routingKey, payload);
    }

    public <T> void publish(String requestId, String routingKey, T payload) {
        try (Channel channel = RabbitConnectionManager.getConnection().createChannel()) {
            LoggerUtils.info(clazz, "publish", "start publish message",
                    requestId, JsonSerializer.toJson(payload));
            LoggerUtils.info(clazz, "publish", "exchangeName", requestId, exchangeName);
            LoggerUtils.info(clazz, "publish", "routing key", requestId, routingKey);
            LoggerUtils.info(clazz, "publish", "exchange durable", requestId, String.valueOf(true));
 
            channel.exchangeDeclare(
                    exchangeName,
                    BuiltinExchangeType.DIRECT,
                    true
            );

            MQMessage<T> message = new MQMessage<>(requestId, payload);

            channel.basicPublish(
                    exchangeName,
                    routingKey,
                    MessageProperties.PERSISTENT_BASIC,
                    JsonSerializer.toJsonBytes(message)
            );

            LoggerUtils.info(clazz, "publish", "end publish message",
                    requestId, "PUBLIC SUCCESS");
        } catch (Exception e) {
            LoggerUtils.error(clazz, "publish", "ex publish message",
                    requestId, e.getMessage());
            throw new RuntimeException(
                    "Direct publish failed exchange=" + exchangeName + ", routingKey=" + routingKey,
                    e
            );
        }
    }
}
