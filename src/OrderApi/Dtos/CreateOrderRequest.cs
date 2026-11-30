namespace OrderApi.Dtos;

public record OrderItemDto(string ProductName, int Quantity);

public record CreateOrderRequest(string CustomerName, List<OrderItemDto> Items);