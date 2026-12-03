using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Npgsql;
using Spiceport.Api;
using Spiceport.Datastore;

namespace Spiceport.Hosting.Tests;

public sealed class ApiReadinessTests(PostgresFixture fixture) : IClassFixture<PostgresFixture>
{
    [Fact]
    public async Task Readiness_requires_completed_startup_and_available_storage()
    {
        var ct = TestContext.Current.CancellationToken;
        var connectionString = await fixture.CreateDatabase(ct);
        var readiness = new ApiReadiness();
        var health = CreateCheck(connectionString, readiness);
        Assert.Equal(HealthStatus.Unhealthy, (await health.CheckHealthAsync(new(), ct)).Status);
        readiness.MarkReady();
        Assert.Equal(HealthStatus.Healthy, (await health.CheckHealthAsync(new(), ct)).Status);
    }

    [Fact]
    public async Task A_readable_datastore_head_does_not_hide_unavailable_postgres_storage()
    {
        var ct = TestContext.Current.CancellationToken;
        var connectionString = new NpgsqlConnectionStringBuilder(await fixture.CreateDatabase(ct))
        {
            Database = "missing_" + Guid.NewGuid().ToString("N"),
        };
        var readiness = new ApiReadiness();
        readiness.MarkReady();
        var health = CreateCheck(connectionString.ConnectionString, readiness);
        Assert.Equal(HealthStatus.Unhealthy, (await health.CheckHealthAsync(new(), ct)).Status);
    }

    private static DatastoreReadinessHealthCheck CreateCheck(string connectionString, ApiReadiness readiness)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ConnectionStrings:OrleansStorage"] = connectionString,
        }).Build();
        return new DatastoreReadinessHealthCheck(new ReferenceDatastore(), readiness, configuration);
    }
}
