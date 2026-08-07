using BenchmarkDotNet.Attributes;
using PostgresColumnMigrationTest.Backfill;
using PostgresColumnMigrationTest.Data;
using PostgresColumnMigrationTest.Seeding;

namespace PostgresColumnMigrationTest.Benchmarks;

/// <summary>
/// Sequential vs. parallel content backfill over the same 1 000 x 500 KB data set.
///
/// Both methods run with logging suppressed — BenchmarkDotNet reads the benchmark process's
/// stdout, and per-batch progress lines would both pollute and slow the measurement.
/// </summary>
public class ContentMigrationBenchmark
{
    private const int RowCount = 1000;
    private const int ContentSizeBytes = 500 * 1024;
    private const int BatchSize = 100;

    /// <summary>
    /// Both benchmarks run for every value — Sequential ignores it. That costs redundant sequential
    /// runs, but it gives each parallel level a baseline measured in the same session instead of
    /// one shared baseline measured at a different time, and it doubles as a stability check on
    /// the sequential number.
    /// </summary>
    [Params(1, 2, 4, 8)]
    public int ParallelismLevel { get; set; }

    [GlobalSetup]
    public void GlobalSetup()
    {
        Db.EnsureDatabaseExistsAsync().GetAwaiter().GetResult();
        Db.CreateTablesAsync().GetAwaiter().GetResult();
        Seeder.SeedDocumentsOldAsync(RowCount, ContentSizeBytes).GetAwaiter().GetResult();
        Db.ResyncIdentitySequenceAsync().GetAwaiter().GetResult();
    }

    /// <summary>
    /// Every iteration has to start from "nothing migrated", otherwise the second and later
    /// iterations find every row already done and measure an empty scan.
    /// </summary>
    [IterationSetup]
    public void IterationSetup() => Db.ResetDocumentsNewAsync().GetAwaiter().GetResult();

    [Benchmark(Baseline = true, Description = "Sequential")]
    public Task<ContentBackfillStats> Sequential() =>
        ContentMigrator.MigrateContentAsync(BatchSize, quiet: true);

    [Benchmark(Description = "Parallel")]
    public Task<ContentBackfillStats> Parallel() =>
        ContentMigrator.MigrateContentParallelAsync(BatchSize, ParallelismLevel, quiet: true);
}
