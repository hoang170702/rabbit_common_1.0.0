package rabbit.rabbit_common_spring.base.core;

public interface MessageHandler<T> {
    void handleMessage(T message) throws Exception;
}
