using System.Reflection;
using Npgsql;

namespace Spiceport.StorageInitializer;

/// <summary>Initializes the stock Orleans AdoNet storage schema without changing existing grain state.</summary>
public static class OrleansStorageInitializer
{
    private const long InitializationLock = 0x5350494345504F52;

    /// <returns>True if this invocation created the schema; false if it was already initialized.</returns>
    public static async Task<bool> InitializeAsync(string connectionString, CancellationToken cancellationToken = default)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        // Serialize concurrent AppHost starts and commit both scripts atomically.
        await using (var command = new NpgsqlCommand("SELECT pg_advisory_xact_lock(@key); SET LOCAL search_path = public;", connection, transaction))
        {
            command.Parameters.AddWithValue("key", InitializationLock);
            await command.ExecuteNonQueryAsync(cancellationToken);
        }

        bool queriesExist;
        bool storageExists;
        await using (var command = new NpgsqlCommand(
            "SELECT to_regclass('public.orleansquery') IS NOT NULL, to_regclass('public.orleansstorage') IS NOT NULL;", connection, transaction))
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            await reader.ReadAsync(cancellationToken);
            queriesExist = reader.GetBoolean(0);
            storageExists = reader.GetBoolean(1);
        }
        if (queriesExist != storageExists)
            throw new InvalidOperationException("Incomplete Orleans storage schema. Repair the existing database before starting the API; no tables have been changed.");

        var created = !queriesExist;
        if (created)
        {
            foreach (var name in new[] { "PostgreSQL-Main.sql", "PostgreSQL-Persistence.sql" })
            {
                await using var stream = Assembly.GetExecutingAssembly().GetManifestResourceStream($"Spiceport.StorageInitializer.Sql.{name}")
                    ?? throw new InvalidOperationException($"Embedded Orleans schema script is missing: {name}");
                using var reader = new StreamReader(stream);
                var sql = await reader.ReadToEndAsync(cancellationToken);
                await using var command = new NpgsqlCommand(sql, connection, transaction);
                await command.ExecuteNonQueryAsync(cancellationToken);
            }
        }
        await using (var command = new NpgsqlCommand("""
            SELECT count(*) FROM public.orleansquery
            WHERE querykey IN ('ReadFromStorageKey', 'WriteToStorageKey', 'ClearStorageKey')
              AND querytext IS NOT NULL AND length(trim(querytext)) > 0;
            """, connection, transaction))
        {
            if (Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken)) != 3)
                throw new InvalidOperationException("Orleans storage queries are incomplete. Repair the existing schema before starting the API.");
        }
        await transaction.CommitAsync(cancellationToken);
        return created;
    }
}
