using DotNet.Testcontainers.Builders;
using Npgsql;
using Spiceport.StorageInitializer;
using Testcontainers.PostgreSql;

namespace Spiceport.Hosting.Tests;

public sealed class PostgresFixture : IAsyncLifetime
{
    private PostgreSqlContainer? _container;
    public bool Available { get; private set; }
    public string? SkipReason { get; private set; }

    public async ValueTask InitializeAsync()
    {
        try
        {
            _container = new PostgreSqlBuilder("postgres:17-alpine").Build();
            await _container.StartAsync();
            Available = true;
        }
        catch (DockerUnavailableException exception)
        {
            SkipReason = exception.Message;
        }
    }

    public async Task<string> CreateDatabase(CancellationToken cancellationToken)
    {
        Assert.SkipUnless(Available, SkipReason ?? "Docker is unavailable.");
        var name = "init_" + Guid.NewGuid().ToString("N");
        var connectionString = new NpgsqlConnectionStringBuilder(_container!.GetConnectionString());
        await using var connection = new NpgsqlConnection(connectionString.ConnectionString);
        await connection.OpenAsync(cancellationToken);
        await using var command = new NpgsqlCommand($"CREATE DATABASE {name};", connection);
        await command.ExecuteNonQueryAsync(cancellationToken);
        connectionString.Database = name;
        return connectionString.ConnectionString;
    }

    public async ValueTask DisposeAsync()
    {
        if (_container is not null)
            await _container.DisposeAsync();
    }
}

public sealed class StorageInitializationTests(PostgresFixture fixture) : IClassFixture<PostgresFixture>
{
    [Fact]
    public async Task Reinitialization_preserves_existing_grain_payloads()
    {
        var ct = TestContext.Current.CancellationToken;
        var connection = await fixture.CreateDatabase(ct);
        Assert.True(await OrleansStorageInitializer.InitializeAsync(connection, ct));
        await Execute(connection, """
            INSERT INTO public.orleansstorage
            (grainidhash, grainidn0, grainidn1, graintypehash, graintypestring, serviceid, payloadbinary, modifiedon, version)
            VALUES (1, 1, 1, 1, 'test', 'test', decode('010203', 'hex'), CURRENT_TIMESTAMP, 1);
            """, ct);
        Assert.False(await OrleansStorageInitializer.InitializeAsync(connection, ct));
        Assert.Equal(1L, await Scalar(connection,
            "SELECT count(*) FROM public.orleansstorage WHERE payloadbinary = decode('010203', 'hex');", ct));
    }

    [Fact]
    public async Task Concurrent_initializers_create_the_schema_once()
    {
        var ct = TestContext.Current.CancellationToken;
        var connection = await fixture.CreateDatabase(ct);
        var results = await Task.WhenAll(Enumerable.Range(0, 4)
            .Select(_ => OrleansStorageInitializer.InitializeAsync(connection, ct)));
        Assert.Single(results, created => created);
    }

    [Fact]
    public async Task Partial_existing_schema_is_rejected_without_repairing_or_dropping_data()
    {
        var ct = TestContext.Current.CancellationToken;
        var connection = await fixture.CreateDatabase(ct);
        await Execute(connection, "CREATE TABLE public.orleansquery (id integer); INSERT INTO public.orleansquery VALUES (42);", ct);
        await Assert.ThrowsAsync<InvalidOperationException>(() => OrleansStorageInitializer.InitializeAsync(connection, ct));
        Assert.Equal(42L, await Scalar(connection, "SELECT id::bigint FROM public.orleansquery;", ct));
        Assert.Equal(0L, await Scalar(connection,
            "SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tablename = 'orleansstorage';", ct));
    }

    [Fact]
    public async Task Missing_provider_queries_fail_validation()
    {
        var ct = TestContext.Current.CancellationToken;
        var connection = await fixture.CreateDatabase(ct);
        await OrleansStorageInitializer.InitializeAsync(connection, ct);
        await Execute(connection, "DELETE FROM public.orleansquery WHERE querykey = 'WriteToStorageKey';", ct);
        await Assert.ThrowsAsync<InvalidOperationException>(() => OrleansStorageInitializer.InitializeAsync(connection, ct));
    }

    [Fact]
    public async Task A_failure_in_the_second_script_rolls_back_both_scripts()
    {
        var ct = TestContext.Current.CancellationToken;
        var connection = await fixture.CreateDatabase(ct);
        await Execute(connection, "CREATE TABLE public.unrelated(id integer); CREATE INDEX ix_orleansstorage ON public.unrelated(id);", ct);
        await Assert.ThrowsAsync<PostgresException>(() => OrleansStorageInitializer.InitializeAsync(connection, ct));
        Assert.Equal(0L, await Scalar(connection,
            "SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tablename IN ('orleansquery', 'orleansstorage');", ct));
        Assert.Equal(1L, await Scalar(connection,
            "SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tablename = 'unrelated';", ct));
    }

    private static async Task Execute(string connectionString, string sql, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> Scalar(string connectionString, string sql, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct));
    }
}
