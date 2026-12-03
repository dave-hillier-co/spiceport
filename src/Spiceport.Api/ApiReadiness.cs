using Microsoft.Extensions.Diagnostics.HealthChecks;
using Npgsql;
using Spiceport.Datastore;

namespace Spiceport.Api;

public sealed class ApiReadiness
{
    private int _ready;
    public bool IsReady => Volatile.Read(ref _ready) == 1;
    public void MarkReady() => Volatile.Write(ref _ready, 1);
}

public sealed class DatastoreReadinessHealthCheck(IDatastore datastore, ApiReadiness readiness, IConfiguration configuration) : IHealthCheck
{
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        if (!readiness.IsReady)
            return HealthCheckResult.Unhealthy("API initialization is not complete.");
        try
        {
            await datastore.HeadRevision(cancellationToken);
            // A warm sequencer can return its head from memory even while durable storage is down.
            var primary = configuration.GetConnectionString("OrleansStorage");
            var connectionString = string.IsNullOrWhiteSpace(primary) ? configuration["Storage:ConnectionString"] : primary;
            if (!string.IsNullOrWhiteSpace(connectionString))
            {
                await using var connection = new NpgsqlConnection(connectionString);
                await connection.OpenAsync(cancellationToken);
                await using var command = new NpgsqlCommand("SELECT 1;", connection) { CommandTimeout = 5 };
                await command.ExecuteScalarAsync(cancellationToken);
            }
            return HealthCheckResult.Healthy();
        }
        catch (Exception exception) when (!cancellationToken.IsCancellationRequested)
        {
            return HealthCheckResult.Unhealthy("The Orleans datastore is unavailable.", exception);
        }
    }
}
