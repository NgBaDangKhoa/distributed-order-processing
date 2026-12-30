using NotificationService.Hubs;
using NotificationService.Workers;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSignalR();
builder.Services.AddHostedService<OrderStatusConsumer>();
builder.Services.AddHealthChecks();

builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(policy =>
        policy.SetIsOriginAllowed(_ => true)
              .AllowAnyMethod()
              .AllowAnyHeader()
              .AllowCredentials());
});

var app = builder.Build();

app.UseCors();
app.MapHealthChecks("/health");
app.MapHub<OrderNotificationHub>("/orderHub");
app.MapGet("/health", () => Results.Ok(new
{
    service = "NotificationService",
    status = "Healthy",
    timestamp = DateTime.UtcNow
}));
app.Run();