namespace OrderWorker.Events;

public record OrderItemEvent(string ProductName, int Quantity);

public record OrderCreatedEvent(
    Guid OrderId,
    string CustomerName,
    string Status,
    DateTime CreatedAt,
    List<OrderItemEvent> Items);

public record OrderStatusChangedEvent(
    Guid OrderId,
    string CustomerName,
    string Status,
    string Message,
    DateTime UpdatedAt);