using System.Diagnostics;
using Microsoft.EntityFrameworkCore;
using PostgresColumnMigrationTest.Data;

namespace PostgresColumnMigrationTest.Seeding;

public static class Seeder
{
    /// <summary>
    /// 500 KB payloads mean the whole set is ~500 MB, so rows are inserted in small batches and
    /// the change tracker is cleared between them — otherwise every generated array stays
    /// referenced until <c>SaveChanges</c>.
    /// </summary>
    private const int BatchSize = 25;

    public static async Task SeedDocumentsOldAsync(int rowCount, int contentSizeBytes, CancellationToken ct = default)
    {
        await using var db = new AppDbContext();
        db.ChangeTracker.AutoDetectChangesEnabled = false;

        var existing = await db.DocumentsOld
            .Where(d => d.ID <= rowCount)
            .Select(d => d.ID)
            .ToHashSetAsync(ct);

        var missing = Enumerable.Range(1, rowCount).Where(id => !existing.Contains(id)).ToArray();

        if (missing.Length == 0)
        {
            Console.WriteLine($"All {rowCount:N0} rows already present in \"DocumentsOld\" — nothing to seed.");
            return;
        }

        Console.WriteLine(
            $"Seeding {missing.Length:N0} row(s) of {contentSizeBytes / 1024:N0} KB " +
            $"(~{(long)missing.Length * contentSizeBytes / 1024 / 1024:N0} MB total), batch size {BatchSize}...");

        var stopwatch = Stopwatch.StartNew();
        var inserted = 0;

        foreach (var batch in missing.Chunk(BatchSize))
        {
            foreach (var id in batch)
            {
                db.DocumentsOld.Add(new DocumentOld
                {
                    ID = id,
                    Name = ContentGenerator.CreateName(id),
                    Content = ContentGenerator.Create(id, contentSizeBytes),
                });
            }

            await db.SaveChangesAsync(ct);
            db.ChangeTracker.Clear();

            inserted += batch.Length;
            if (inserted % (BatchSize * 8) == 0 || inserted == missing.Length)
            {
                var mbPerSecond = (double)inserted * contentSizeBytes / 1024 / 1024 / stopwatch.Elapsed.TotalSeconds;
                Console.WriteLine(
                    $"  {inserted,6:N0} / {missing.Length:N0} rows  " +
                    $"({stopwatch.Elapsed.TotalSeconds,6:F1}s, {mbPerSecond:F1} MB/s)");
            }
        }

        stopwatch.Stop();
        Console.WriteLine($"Seeded {inserted:N0} row(s) in {stopwatch.Elapsed.TotalSeconds:F1}s.");
    }
}
