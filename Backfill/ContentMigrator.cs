using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;
using PostgresColumnMigrationTest.Data;

namespace PostgresColumnMigrationTest.Backfill;

/// <summary>
/// Copies <c>DocumentsOld.Content</c> into <c>DocumentsNew</c> in batches, one transaction and one
/// advisory lock per row.
///
/// The old column is deliberately left in place: it is the rollback. Nulling it out during the
/// backfill would make every migrated row unrecoverable the moment anything goes wrong.
/// </summary>
public static class ContentMigrator
{
    /// <summary>
    /// Advisory-lock "class" id. Namespacing the lock keeps it from colliding with any other
    /// advisory lock in the system that happens to use the same document id.
    /// </summary>
    private const int LockNamespace = 4711;

    // The three statements below run as plain commands rather than through EF's SqlQueryRaw.
    // EF composes raw SQL into a subquery, which both breaks on a trailing semicolon and puts a
    // rewrite between the written statement and the executed one — not what you want for a
    // protocol whose correctness is about exactly when each statement runs.

    private const string TryLockSql =
        "SELECT pg_try_advisory_xact_lock($1, $2)";

    /// <summary>
    /// Returns no row at all when the document has been deleted, which is why the caller treats a
    /// null result as "vanished" rather than as false.
    /// </summary>
    private const string IsMigratedSql =
        """SELECT "IsMigrated" FROM "DocumentsOld" WHERE "ID" = $1""";

    /// <summary>
    /// Server-side copy — the payload never travels to the client and back. The upsert makes the
    /// step idempotent, so a crashed or re-run backfill converges instead of failing.
    ///
    /// Copy and flag flip are one statement via a data-modifying CTE, so they cannot come apart:
    /// the flag now lives on a different table from the content, and a flag set without the
    /// content behind it would point the read path at nothing.
    /// </summary>
    private const string CopyContentSql =
        """
        WITH copied AS (
            INSERT INTO "DocumentsNew" ("ID", "Content")
            SELECT "ID", "Content"
            FROM "DocumentsOld"
            WHERE "ID" = $1
            ON CONFLICT ("ID") DO UPDATE
                SET "Content" = EXCLUDED."Content"
            RETURNING "ID"
        )
        UPDATE "DocumentsOld" o
        SET "IsMigrated" = true
        FROM copied c
        WHERE o."ID" = c."ID"
        """;

    /// <summary>Processes one batch of ids, recording an outcome per row.</summary>
    private delegate Task BatchProcessor(int[] ids, Counters counters, CancellationToken ct);

    /// <summary>
    /// Sequential backfill: rows within a batch are migrated one at a time on a single connection.
    /// </summary>
    public static async Task<ContentBackfillStats> MigrateContentAsync(
        int batchSize = 100,
        TimeSpan delayBetweenBatches = default,
        int maxPasses = 5,
        bool quiet = false,
        CancellationToken ct = default)
    {
        await using var worker = new AppDbContext();

        return await RunAsync("sequential", batchSize, delayBetweenBatches, maxPasses, quiet,
            async (ids, counters, token) =>
            {
                foreach (var id in ids)
                {
                    token.ThrowIfCancellationRequested();
                    counters.Record(await TryMigrateRowAsync(worker, id, quiet, token));
                }
            },
            ct);
    }

    /// <summary>
    /// Parallel backfill: rows within a batch are migrated concurrently, up to
    /// <paramref name="parallelismLevel"/> at a time. Batches themselves stay sequential — the
    /// scan has to see the effect of the previous batch to advance correctly.
    ///
    /// Each concurrent row needs its own <see cref="AppDbContext"/>: a DbContext is not
    /// thread-safe, and more importantly a single connection cannot hold more than one
    /// transaction, which is exactly what the per-row advisory lock is scoped to.
    /// </summary>
    public static async Task<ContentBackfillStats> MigrateContentParallelAsync(
        int batchSize = 100,
        int parallelismLevel = 8,
        TimeSpan delayBetweenBatches = default,
        int maxPasses = 5,
        bool quiet = false,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(parallelismLevel, 1);

        await using var contexts = new ContextPool();

        return await RunAsync($"parallel x{parallelismLevel}", batchSize, delayBetweenBatches, maxPasses, quiet,
            (ids, counters, token) => Parallel.ForEachAsync(
                ids,
                new ParallelOptions { MaxDegreeOfParallelism = parallelismLevel, CancellationToken = token },
                async (id, rowToken) =>
                {
                    var db = contexts.Rent();
                    var outcome = RowOutcome.Failed;
                    try
                    {
                        outcome = await TryMigrateRowAsync(db, id, quiet, rowToken);
                        counters.Record(outcome);
                    }
                    finally
                    {
                        // A context that threw may be sitting on a broken connection or an
                        // un-rolled-back transaction; retire it rather than handing it to the
                        // next row.
                        if (outcome == RowOutcome.Failed)
                        {
                            await db.DisposeAsync();
                        }
                        else
                        {
                            contexts.Return(db);
                        }
                    }
                }),
            ct);
    }

    private static async Task<ContentBackfillStats> RunAsync(
        string label,
        int batchSize,
        TimeSpan delayBetweenBatches,
        int maxPasses,
        bool quiet,
        BatchProcessor processBatch,
        CancellationToken ct)
    {
        // Dedicated context for the batch scan so it never competes with the workers' transactions.
        await using var scan = new AppDbContext();

        var stopwatch = Stopwatch.StartNew();
        var counters = new Counters();
        var passesRun = 0;

        if (!quiet)
        {
            Console.WriteLine($"Backfilling \"Content\" into \"DocumentsNew\" ({label}, batch size {batchSize})...");
        }

        for (var pass = 1; pass <= maxPasses; pass++)
        {
            passesRun = pass;
            var retryableBefore = counters.SkippedLocked + counters.Failed;

            // Keyset pagination rather than OFFSET, and rather than relying on the result set
            // shrinking as rows migrate: rows that get skipped must not stall the scan behind them.
            var afterId = 0;

            while (true)
            {
                var ids = await FetchBatchAsync(scan, afterId, batchSize, ct);
                if (ids.Length == 0)
                {
                    break;
                }

                afterId = ids[^1];
                counters.Batches++;

                await processBatch(ids, counters, ct);

                if (!quiet)
                {
                    Console.WriteLine(
                        $"  pass {pass} batch {counters.Batches,3}: up to ID {afterId,6} — " +
                        $"{counters.Migrated:N0} migrated, {counters.SkippedLocked:N0} locked, " +
                        $"{counters.AlreadyMigrated:N0} already done, {counters.Vanished:N0} vanished, " +
                        $"{counters.Failed:N0} failed");
                }

                // Crude throttle. A production backfill would steer this off replica lag and
                // application latency rather than a fixed sleep.
                if (delayBetweenBatches > TimeSpan.Zero)
                {
                    await Task.Delay(delayBetweenBatches, ct);
                }
            }

            var retryable = counters.SkippedLocked + counters.Failed - retryableBefore;
            if (retryable == 0)
            {
                break;
            }

            if (!quiet)
            {
                Console.WriteLine($"  pass {pass}: {retryable:N0} row(s) locked or failed — retrying");
            }
        }

        stopwatch.Stop();

        return new ContentBackfillStats
        {
            Migrated = counters.Migrated,
            SkippedLocked = counters.SkippedLocked,
            AlreadyMigrated = counters.AlreadyMigrated,
            Vanished = counters.Vanished,
            Failed = counters.Failed,
            Batches = counters.Batches,
            Passes = passesRun,
            Remaining = await CountRemainingAsync(scan, ct),
            Mismatched = await CountMismatchedAsync(scan, ct),
            Elapsed = stopwatch.Elapsed,
        };
    }

    private static async Task<RowOutcome> TryMigrateRowAsync(
        AppDbContext db, int id, bool quiet, CancellationToken ct)
    {
        try
        {
            return await MigrateRowAsync(db, id, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Logged and counted, not rethrown: one poisoned row must not abort the whole backfill.
            // It stays unmigrated, so the next pass (or the next run) picks it up again.
            if (!quiet)
            {
                Console.WriteLine($"    ID {id} failed: {ex.GetType().Name}: {ex.Message}");
            }

            return RowOutcome.Failed;
        }
    }

    private static async Task<RowOutcome> MigrateRowAsync(AppDbContext db, int id, CancellationToken ct)
    {
        await using var transaction = await db.Database.BeginTransactionAsync(ct);

        // 1. Take the lock FIRST. pg_try_ rather than the blocking variant so the backfill never
        //    queues behind a live user write — it gives up the row and retries on the next pass.
        var lockAcquired = (bool)(await ScalarAsync(db, TryLockSql, ct, LockNamespace, id))!;

        if (!lockAcquired)
        {
            await transaction.RollbackAsync(ct);
            return RowOutcome.SkippedLocked;
        }

        // 2. Only now read the flag. Reading it before acquiring the lock is the lost-update hole:
        //    a concurrent writer can flip it in between, and this transaction would then act on an
        //    answer that was already stale by the time it held the lock.
        var flag = await ScalarAsync(db, IsMigratedSql, ct, id);

        if (flag is null)
        {
            // No row: deleted between the batch scan and the lock.
            await transaction.RollbackAsync(ct);
            return RowOutcome.Vanished;
        }

        if ((bool)flag)
        {
            await transaction.RollbackAsync(ct);
            return RowOutcome.AlreadyMigrated;
        }

        // 3. Copy and flip the flag in one statement, so "content is present" and "content is
        //    authoritative" can never disagree.
        var affected = await NonQueryAsync(db, CopyContentSql, ct, id);

        // Commit releases the advisory lock (it is transaction-scoped).
        await transaction.CommitAsync(ct);

        // The advisory lock does not block DELETE, so the row can still disappear after the flag
        // read — a committed delete becomes visible to the next statement at READ COMMITTED.
        return affected == 1 ? RowOutcome.Migrated : RowOutcome.Vanished;
    }

    /// <summary>
    /// Builds a command on the context's connection, enlisted in the context's current transaction
    /// so it shares the transaction the advisory lock is scoped to. Parameters are positional
    /// (<c>$1</c>, <c>$2</c>).
    /// </summary>
    private static NpgsqlCommand CreateCommand(AppDbContext db, string sql, params object[] parameters)
    {
        var command = (NpgsqlCommand)db.Database.GetDbConnection().CreateCommand();
        command.CommandText = sql;
        command.Transaction = (NpgsqlTransaction?)db.Database.CurrentTransaction?.GetDbTransaction();

        foreach (var parameter in parameters)
        {
            command.Parameters.Add(new NpgsqlParameter { Value = parameter });
        }

        return command;
    }

    private static async Task<object?> ScalarAsync(
        AppDbContext db, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var command = CreateCommand(db, sql, parameters);
        return await command.ExecuteScalarAsync(ct);
    }

    private static async Task<int> NonQueryAsync(
        AppDbContext db, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var command = CreateCommand(db, sql, parameters);
        return await command.ExecuteNonQueryAsync(ct);
    }

    private static Task<int[]> FetchBatchAsync(AppDbContext db, int afterId, int batchSize, CancellationToken ct) =>
        UnmigratedQuery(db)
            .Where(d => d.ID > afterId)
            .OrderBy(d => d.ID)
            .Select(d => d.ID)
            .Take(batchSize)
            .ToArrayAsync(ct);

    private static Task<int> CountRemainingAsync(AppDbContext db, CancellationToken ct) =>
        UnmigratedQuery(db).CountAsync(ct);

    /// <summary>
    /// With the flag on the parent this is a single-table predicate, which is what makes the
    /// partial index usable — the previous shape needed an anti-join against the child.
    /// </summary>
    private static IQueryable<DocumentOld> UnmigratedQuery(AppDbContext db) =>
        db.DocumentsOld.Where(d => !d.IsMigrated);

    /// <summary>
    /// Completeness check, server-side. Counts rows that claim to be migrated but are not backed
    /// by matching content — either the child row is missing entirely, or its digest differs from
    /// the source. The missing-child case only became possible once the flag moved off the child,
    /// so it is checked explicitly rather than assumed away.
    /// </summary>
    private static async Task<int> CountMismatchedAsync(AppDbContext db, CancellationToken ct) =>
        await db.Database.SqlQueryRaw<int>(
            """
            SELECT count(*)::int AS "Value"
            FROM "DocumentsOld" o
            LEFT JOIN "DocumentsNew" n ON n."ID" = o."ID"
            WHERE o."IsMigrated"
              AND (n."ID" IS NULL OR md5(o."Content") IS DISTINCT FROM md5(n."Content"))
            """).SingleAsync(ct);

    private enum RowOutcome
    {
        Migrated,
        SkippedLocked,
        AlreadyMigrated,
        Vanished,
        Failed,
    }

    /// <summary>
    /// Keeps at most <c>parallelismLevel</c> contexts alive and reuses them across rows, so the
    /// parallel path is not measuring DbContext construction. Npgsql pools the physical
    /// connections underneath.
    /// </summary>
    private sealed class ContextPool : IAsyncDisposable
    {
        private readonly ConcurrentBag<AppDbContext> _available = [];

        public AppDbContext Rent() => _available.TryTake(out var db) ? db : new AppDbContext();

        public void Return(AppDbContext db) => _available.Add(db);

        public async ValueTask DisposeAsync()
        {
            while (_available.TryTake(out var db))
            {
                await db.DisposeAsync();
            }
        }
    }

    /// <summary>Counters are incremented from multiple threads on the parallel path.</summary>
    private sealed class Counters
    {
        private int _migrated;
        private int _skippedLocked;
        private int _alreadyMigrated;
        private int _vanished;
        private int _failed;

        public int Migrated => Volatile.Read(ref _migrated);
        public int SkippedLocked => Volatile.Read(ref _skippedLocked);
        public int AlreadyMigrated => Volatile.Read(ref _alreadyMigrated);
        public int Vanished => Volatile.Read(ref _vanished);
        public int Failed => Volatile.Read(ref _failed);

        /// <summary>Only ever touched by the batch loop, which is single-threaded.</summary>
        public int Batches;

        public void Record(RowOutcome outcome)
        {
            switch (outcome)
            {
                case RowOutcome.Migrated: Interlocked.Increment(ref _migrated); break;
                case RowOutcome.SkippedLocked: Interlocked.Increment(ref _skippedLocked); break;
                case RowOutcome.AlreadyMigrated: Interlocked.Increment(ref _alreadyMigrated); break;
                case RowOutcome.Vanished: Interlocked.Increment(ref _vanished); break;
                case RowOutcome.Failed: Interlocked.Increment(ref _failed); break;
            }
        }
    }
}
