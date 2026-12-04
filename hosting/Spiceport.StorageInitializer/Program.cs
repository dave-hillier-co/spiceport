using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Spiceport.ServiceDefaults;
using Spiceport.StorageInitializer;

var builder = Host.CreateApplicationBuilder(args);
builder.AddServiceDefaults();
using var host = builder.Build();
await host.StartAsync();
try
{
    var connectionString = builder.Configuration.GetConnectionString("OrleansStorage");
    if (string.IsNullOrWhiteSpace(connectionString))
        throw new InvalidOperationException("ConnectionStrings:OrleansStorage is required for storage initialization.");

    var created = await OrleansStorageInitializer.InitializeAsync(
        connectionString,
        host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping);
    host.Services.GetRequiredService<ILoggerFactory>().CreateLogger("StorageInitializer")
        .LogInformation("Orleans storage initialization completed. Created: {Created}", created);
}
finally
{
    await host.StopAsync();
}
