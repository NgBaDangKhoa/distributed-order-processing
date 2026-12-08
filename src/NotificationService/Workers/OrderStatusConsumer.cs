using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.SignalR;
using NotificationService.Hubs;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace NotificationService.Workers;

public class OrderStatusConsumer : BackgroundService
{
    private readonly IHubContext<OrderNotificationHub> _hubContext;
    private readonly IConfiguration _configuration;
    private readonly ILogger<OrderStatusConsumer> _logger;

    public OrderStatusConsumer(IHubContext<OrderNotificationHub> hubContext, IConfiguration configuration, ILogger<OrderStatusConsumer> logger)
    {
        _hubContext = hubContext;
        _configuration = configuration;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var host = _configuration["RabbitMQ:Host"] ?? "localhost";
        var user = _configuration["RabbitMQ:User"] ?? "guest";
        var pass = _configuration["RabbitMQ:Password"] ?? "guest";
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
                await channel.QueueDeclareAsync(statusQueue, durable: true, exclusive: false, autoDelete: false, cancellationToken: stoppingToken);

                _logger.LogInformation("[NotificationService] Da ket noi RabbitMQ va dang lang nghe '{Queue}'...", statusQueue);
                break;
            }
            catch (Exception ex)
            {
                _logger.LogWarning("[NotificationService] Chua ket noi duoc RabbitMQ ({Msg}). Thu lai sau 5 giay...", ex.Message);
                await Task.Delay(5000, stoppingToken);
            }
        }

        if (channel is null || connection is null) return;

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var json = Encoding.UTF8.GetString(ea.Body.ToArray());
            try
            {
                var statusData = JsonSerializer.Deserialize<JsonElement>(json);
                _logger.LogInformation("[NotificationService] Day thong bao SignalR toi Client: {Payload}", json);

                await _hubContext.Clients.All.SendAsync("ReceiveOrderStatus", statusData, stoppingToken);
                await channel.BasicAckAsync(ea.DeliveryTag, false, stoppingToken);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "[NotificationService] Loi xu ly su kien trang thai.");
                await channel.BasicNackAsync(ea.DeliveryTag, false, false, stoppingToken);
            }
        };

        await channel.BasicConsumeAsync(statusQueue, autoAck: false, consumer: consumer, cancellationToken: stoppingToken);
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }
}