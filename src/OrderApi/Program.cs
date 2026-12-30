using Microsoft.EntityFrameworkCore;
using OrderApi.Data;
using OrderApi.Dtos;
using OrderApi.Messaging;
using OrderApi.Models;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddDbContext<OrderDbContext>(options =>
    options.UseNpgsql(builder.Configuration.GetConnectionString("DefaultConnection")));

builder.Services.AddSingleton<RabbitMqPublisher>();
builder.Services.AddHealthChecks();

builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(policy =>
        policy.AllowAnyOrigin()
              .AllowAnyMethod()
              .AllowAnyHeader());
});

var app = builder.Build();

app.UseCors();

// Tự động tạo bảng trong PostgreSQL khi khởi động
using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();
    db.Database.EnsureCreated();
}

app.MapHealthChecks("/health");

// 1. POST /orders - Tạo đơn hàng mới và đẩy yêu cầu vào RabbitMQ
app.MapPost("/orders", async (CreateOrderRequest request, OrderDbContext db, RabbitMqPublisher publisher, ILogger<Program> logger) =>
{
    if (string.IsNullOrWhiteSpace(request.CustomerName) || request.Items == null || request.Items.Count == 0)
    {
        return Results.BadRequest(new { Message = "Ten khach hang va danh sach san pham khong duoc de trong." });
    }

    var order = new Order
    {
        CustomerName = request.CustomerName,
        Status = "Pending",
        CreatedAt = DateTime.UtcNow,
        Items = request.Items.Select(i => new OrderItem
        {
            ProductName = i.ProductName,
            Quantity = i.Quantity
        }).ToList()
    };

    db.Orders.Add(order);
    await db.SaveChangesAsync();

    logger.LogInformation("[OrderApi] Da luu don hang {OrderId} cho khach {Customer} voi trang thai Pending", order.Id, order.CustomerName);

    try
    {
        await publisher.PublishOrderCreatedAsync(new
        {
            OrderId = order.Id,
            order.CustomerName,
            order.Status,
            order.CreatedAt,
            Items = order.Items.Select(i => new { i.ProductName, i.Quantity })
        });
    }
    catch (Exception ex)
    {
        logger.LogError(ex, "[OrderApi] Khong the ket noi RabbitMQ khi gui don {OrderId}. Don hang van duoc luu o trang thai Pending.", order.Id);
    }

    return Results.Created($"/orders/{order.Id}", order);
});

// 2. GET /orders - Lấy danh sách tất cả đơn hàng
app.MapGet("/orders", async (OrderDbContext db) =>
{
    var orders = await db.Orders
        .Include(o => o.Items)
        .OrderByDescending(o => o.CreatedAt)
        .ToListAsync();

    return Results.Ok(orders);
});

// 3. GET /orders/{id} - Tra cứu chi tiết và trạng thái đơn hàng
app.MapGet("/orders/{id:guid}", async (Guid id, OrderDbContext db) =>
{
    var order = await db.Orders
        .Include(o => o.Items)
        .FirstOrDefaultAsync(o => o.Id == id);

    return order is not null ? Results.Ok(order) : Results.NotFound(new { Message = "Khong tim thay don hang." });
});
app.MapGet("/health", async (OrderDbContext db) =>
{
    try
    {
        var canConnectDb = await db.Database.CanConnectAsync();
        return Results.Ok(new
        {
            service = "OrderApi",
            status = canConnectDb ? "Healthy" : "Degraded",
            database = canConnectDb ? "Connected" : "Disconnected",
            timestamp = DateTime.UtcNow
        });
    }
    catch (Exception ex)
    {
        return Results.Problem(detail: ex.Message, statusCode: 503, title: "OrderApi Unhealthy");
    }
});
// Dán đoạn code endpoint retry vào ngay đây (dòng 100):
app.MapPost("/api/orders/{id:guid}/retry", async (Guid id, OrderDbContext db, RabbitMqPublisher publisher) =>
{
    var order = await db.Orders
    .Include(o => o.Items)
    .FirstOrDefaultAsync(o => o.Id == id);
    if (order is null)
        return Results.NotFound(new { message = "Không tìm thấy đơn hàng." });

    if (order.Status != "Failed")
        return Results.BadRequest(new { message = "Chỉ có thể thử lại đơn hàng ở trạng thái Failed." });

    order.Status = "Pending";
    await db.SaveChangesAsync();

    await publisher.PublishOrderCreatedAsync(new
    {
        OrderId = order.Id,
        CustomerName = order.CustomerName,
        TotalAmount = order.Items.Sum(i => i.Quantity),
        CreatedAt = DateTime.UtcNow
    });

    return Results.Ok(new { message = "Đã gửi lại đơn hàng vào hàng đợi xử lý.", order });
});
app.Run();