using System.Text;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using OrderWorker.Data;
using OrderWorker.Events;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace OrderWorker;

public class Worker : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IConfiguration _configuration;
    private readonly ILogger<Worker> _logger;

    public Worker(IServiceScopeFactory scopeFactory, IConfiguration configuration, ILogger<Worker> logger)
    {
        _scopeFactory = scopeFactory;
        _configuration = configuration;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var host = _configuration["RabbitMQ:Host"] ?? "localhost";
        var user = _configuration["RabbitMQ:User"] ?? "guest";
        var pass = _configuration["RabbitMQ:Password"] ?? "guest";
        var orderQueue = _configuration["RabbitMQ:OrderQueue"] ?? "order_created_queue";
        var statusQueue = _configuration["RabbitMQ:StatusQueue"] ?? "order_status_queue";

        var factory = new ConnectionFactory { HostName = host, UserName = user, Password = pass };

        IConnection? connection = null;
        IChannel? channel = null;

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                connection = await factory.CreateConnectionAsync(stoppingToken);
                channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);

                // 1. Khai báo Dead Letter Exchange & Dead Letter Queue
await channel.ExchangeDeclareAsync("orders.dlx", ExchangeType.Direct, durable: true, cancellationToken: stoppingToken);
await channel.QueueDeclareAsync("orders.dlq", durable: true, exclusive: false, autoDelete: false, cancellationToken: stoppingToken);
await channel.QueueBindAsync("orders.dlq", "orders.dlx", "orders.failed", cancellationToken: stoppingToken);

// 2. Gắn DLX/DLQ vào hàng đợi chính orderQueue
var args = new Dictionary<string, object?>
{
    { "x-dead-letter-exchange", "orders.dlx" },
    { "x-dead-letter-routing-key", "orders.failed" }
};
await channel.QueueDeclareAsync(orderQueue, durable: true, exclusive: false, autoDelete: false, arguments: args, cancellationToken: stoppingToken);

// Giữ nguyên dòng statusQueue cũ bên dưới:
await channel.QueueDeclareAsync(statusQueue, durable: true, exclusive: false, autoDelete: false, cancellationToken: stoppingToken);
                await channel.QueueDeclareAsync(statusQueue, durable: true, exclusive: false, autoDelete: false, cancellationToken: stoppingToken);
                await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false, cancellationToken: stoppingToken);

                _logger.LogInformation("[OrderWorker] Da ket noi RabbitMQ va dang lang nghe queue '{Queue}'...", orderQueue);
                break;
            }
            catch (Exception ex)
            {
                _logger.LogWarning("[OrderWorker] Chua the ket noi RabbitMQ ({Message}). Thu lai sau 5 giay...", ex.Message);
                await Task.Delay(5000, stoppingToken);
            }
        }

        if (channel is null || connection is null) return;

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var json = Encoding.UTF8.GetString(ea.Body.ToArray());
            const int maxRetries = 3;
    bool success = false;

    for (int attempt = 1; attempt <= maxRetries; attempt++)
    {
        try
        {
            var orderEvent = JsonSerializer.Deserialize<OrderCreatedEvent>(json, new JsonSerializerOptions { PropertyNameCaseInsensitive = true });
            if (orderEvent is not null)
            {
                await ProcessOrderAsync(orderEvent, channel, statusQueue, stoppingToken);
            }
            success = true;
            break;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "[OrderWorker] Lỗi xử lý đơn lần {Attempt}/{MaxRetries}: {Json}", attempt, maxRetries, json);
            if (attempt < maxRetries)
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
        }
    }

    if (success)
    {
        await channel.BasicAckAsync(ea.DeliveryTag, multiple: false, cancellationToken: stoppingToken);
    }
    else
    {
        _logger.LogError("[OrderWorker] Đơn thất bại sau {MaxRetries} lần thử -> đẩy vào orders.dlq: {Json}", maxRetries, json);
        await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false, cancellationToken: stoppingToken);
    }
        };

        await channel.BasicConsumeAsync(queue: orderQueue, autoAck: false, consumer: consumer, cancellationToken: stoppingToken);
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    private async Task ProcessOrderAsync(OrderCreatedEvent orderEvent, IChannel channel, string statusQueue, CancellationToken ct)
    {
        using var scope = _scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();

        var order = await db.Orders.Include(o => o.Items).FirstOrDefaultAsync(o => o.Id == orderEvent.OrderId, ct);
        if (order is null) return;

        // 1. Chuyển sang Processing
        order.Status = "Processing";
        await db.SaveChangesAsync(ct);
        _logger.LogInformation("[OrderWorker] Don hang {OrderId} -> Processing", order.Id);
        await PublishStatusChangedAsync(channel, statusQueue, order, "Don hang dang duoc kiem tra va xu ly...", ct);

        await Task.Delay(3000, ct); // Giả lập thời gian xử lý 3 giây

        // 2. Chuyển sang Failed nếu sản phẩm chứa từ "fail" hoặc số lượng <= 0, ngược lại Completed
        bool isInvalid = order.Items.Any(i => i.Quantity <= 0 || i.ProductName.Contains("fail", StringComparison.OrdinalIgnoreCase));

        order.Status = isInvalid ? "Failed" : "Completed";
        var msg = isInvalid
            ? "Xu ly that bai: San pham het hang hoac so luong khong hop le."
            : "Don hang da duoc xu ly thanh cong!";

        await db.SaveChangesAsync(ct);
        _logger.LogInformation("[OrderWorker] Don hang {OrderId} -> {Status}", order.Id, order.Status);
        await PublishStatusChangedAsync(channel, statusQueue, order, msg, ct);
    }

    private async Task PublishStatusChangedAsync(IChannel channel, string statusQueue, Models.Order order, string message, CancellationToken ct)
    {
        var payload = JsonSerializer.Serialize(new OrderStatusChangedEvent(order.Id, order.CustomerName, order.Status, message, DateTime.UtcNow));
        var body = Encoding.UTF8.GetBytes(payload);
        await channel.BasicPublishAsync(string.Empty, statusQueue, false, new BasicProperties { Persistent = true }, body, ct);
    }
}