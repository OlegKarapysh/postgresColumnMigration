using BenchmarkDotNet.Running;
using PostgresColumnMigrationTest.Backfill;
using PostgresColumnMigrationTest.Benchmarks;
using PostgresColumnMigrationTest.Data;
using PostgresColumnMigrationTest.Seeding;

if (args.Contains("--benchmark"))
{
    // Seeding and per-iteration reset live in the benchmark's own setup hooks.
    BenchmarkRunner.Run<ContentMigrationBenchmark>(BenchmarkConfig.Create());
    return 0;
}

var rowCount = GetIntArg("--rows", 1000);
var contentSizeBytes = GetIntArg("--size-kb", 500) * 1024;
var batchSize = GetIntArg("--batch-size", 100);
var throttleMs = GetIntArg("--throttle-ms", 0);
var parallelism = GetIntArg("--parallelism", 8);
var reset = args.Contains("--reset");
var migrate = args.Contains("--migrate");
var migrateParallel = args.Contains("--migrate-parallel");

Console.WriteLine($"Target: {new Npgsql.NpgsqlConnectionStringBuilder(AppDbContext.ConnectionString) { Password = null }}");
Console.WriteLine();

await Db.EnsureDatabaseExistsAsync();

if (reset)
{
    await Db.DropTablesAsync();
}

await Db.CreateTablesAsync();
await Seeder.SeedDocumentsOldAsync(rowCount, contentSizeBytes);
await Db.ResyncIdentitySequenceAsync();

var verified = await SeedVerifier.VerifyAsync(rowCount, contentSizeBytes);

ContentBackfillStats? backfill = null;
if (migrate || migrateParallel)
{
    Console.WriteLine();
    Console.WriteLine("Purging \"DocumentsNew\" so the backfill starts from nothing migrated...");
    await Db.ResetDocumentsNewAsync();

    var throttle = TimeSpan.FromMilliseconds(throttleMs);
    backfill = migrateParallel
        ? await ContentMigrator.MigrateContentParallelAsync(batchSize, parallelism, throttle)
        : await ContentMigrator.MigrateContentAsync(batchSize, throttle);

    backfill.Print();
}

await Db.PrintStorageReportAsync();

Console.WriteLine();
Console.WriteLine(verified ? "Seed verified." : "Seed verification FAILED.");
if (backfill is not null)
{
    Console.WriteLine(backfill.IsComplete ? "Backfill complete." : "Backfill INCOMPLETE.");
}

return verified && backfill is not { IsComplete: false } ? 0 : 1;

int GetIntArg(string name, int fallback)
{
    var index = Array.IndexOf(args, name);
    return index >= 0 && index + 1 < args.Length && int.TryParse(args[index + 1], out var value)
        ? value
        : fallback;
}
