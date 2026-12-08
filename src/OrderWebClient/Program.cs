var builder = WebApplication.CreateBuilder(args);
var app = builder.Build();

app.UseDefaultFiles();
app.UseStaticFiles();

app.MapGet("/config", (IConfiguration config) => Results.Ok(new
{
    orderApiUrl = config["Services:OrderApiUrl"] ?? "http://localhost:5001",
    notificationHubUrl = config["Services:NotificationHubUrl"] ?? "http://localhost:5002/orderHub"
}));

app.Run();