package rabbit.rabbit_common_spring.base.config;

import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import ecom.log.utils.LoggerUtils;
import rabbit.rabbit_common_spring.base.model.RabbitConnection;

public class RabbitConnectionManager {
    private static RabbitConnection config;
    private static Connection connection;
    private static final Class<?> clazz = RabbitConnectionManager.class;

    public static synchronized void init(RabbitConnection rabbitConfig) {
        config = rabbitConfig;
    }

    public static synchronized Connection getConnection() {
        try {
            if (config == null) {
                LoggerUtils.error(clazz, "getConnection",
                        "config", "", "config is null");
                throw new IllegalStateException(
                        "RabbitConnectionManager can not init config"
                );
            }

            if (connection == null || !connection.isOpen()) {
                ConnectionFactory factory = new ConnectionFactory();
                factory.setHost(config.getHost());
                factory.setPort(config.getPort());
                factory.setUsername(config.getUsername());
                factory.setPassword(config.getPassword());

                connection = factory.newConnection();
            }

            return connection;

        } catch (Exception e) {
            LoggerUtils.error(clazz, "getConnection",
                    "connect to rabbitmq", "", "");
            throw new RuntimeException("Cannot connect to RabbitMQ", e);
        }
    }


}
