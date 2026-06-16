package rabbit.rabbit_common_spring.base.consumer;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.DeliverCallback;
import com.rabbitmq.client.Delivery;
import ecom.log.utils.LoggerUtils;
import rabbit.rabbit_common_spring.base.config.RabbitConnectionManager;
import rabbit.rabbit_common_spring.base.core.MessageHandler;
import rabbit.rabbit_common_spring.base.json.JsonSerializer;
import rabbit.rabbit_common_spring.base.model.MQMessage;

import java.io.IOException;

public class DirectConsumer<T> {
    private final String exchangeName;
    private final String queueName;
    private final String routingKey;
    private final Class<T> payloadClass;
    private final MessageHandler<T> handler;
    private final int maxRetry;
    private final Class<?> clazz = DirectConsumer.class;


    public DirectConsumer(String exchangeName, String queueName, String routingKey,
                          Class<T> payloadClass, MessageHandler<T> handler, int maxRetry) {
        this.exchangeName = exchangeName;
        this.queueName = queueName;
        this.routingKey = routingKey;
        this.payloadClass = payloadClass;
        this.handler = handler;
        this.maxRetry = maxRetry;
    }

    public void start() {
        try {
            Channel channel = RabbitConnectionManager.getConnection().createChannel();
            channel.exchangeDeclare(
                    exchangeName,
                    BuiltinExchangeType.DIRECT,
                    true
            );
            channel.queueDeclare(
                    queueName,
                    true,
                    false,
                    false,
                    null
            );

            channel.queueBind(queueName, exchangeName, routingKey);
            channel.basicQos(1);

            LoggerUtils.info(clazz, "start", "start consumer", queueName, exchangeName);

            DeliverCallback callback = (consumerTag, delivery) -> {
                long deliveryTag = delivery.getEnvelope().getDeliveryTag();
                MQMessage<T> message = handleMessage(delivery, payloadClass, channel);
                ackBasic(channel, message, deliveryTag);
            };
            chanelBasicConsume(callback, channel);
        } catch (Exception e) {
            throw new RuntimeException("Direct consumer start failed", e);
        }
    }

    private MQMessage<T> handleMessage(Delivery delivery, Class<T> payloadClass, Channel channel) throws IOException {
        try {
            return JsonSerializer.toMQMessage(
                    delivery.getBody(),
                    payloadClass
            );
        } catch (Exception e) {
            LoggerUtils.error(clazz, "handleMessage",
                    "ex handle message", e.getMessage());
            channel.basicReject(delivery.getEnvelope().getDeliveryTag(), false);
            return null;
        }
    }

    private void ackBasic(Channel channel, MQMessage<T> message, long deliveryTag) throws IOException {
        try {
            handler.handleMessage(message.getPayload());

            channel.basicAck(deliveryTag, false);

            LoggerUtils.info(clazz, queueName, "handle message success",
                    message.getRequestId(), message.getPayload().toString());
        } catch (Exception e) {
            if (message.getRetryCount() >= maxRetry) {
                LoggerUtils.error(clazz, queueName, "ex handle message",
                        message.getRequestId(), e);

                channel.basicReject(deliveryTag, false);
            } else {
                LoggerUtils.warn(clazz, queueName, "retry handle message",
                        message.getRequestId(), e);

                channel.basicNack(deliveryTag, false, true);
            }
        }
    }

    private void chanelBasicConsume(DeliverCallback callback, Channel channel) throws IOException {
        channel.basicConsume(
                queueName,
                false,
                callback,
                consumerTag -> LoggerUtils.warn(
                        clazz,
                        "chanelBasicConsume",
                        queueName,
                        consumerTag
                )
        );
    }
}
