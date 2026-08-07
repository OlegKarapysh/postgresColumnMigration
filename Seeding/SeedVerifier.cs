using System.Security.Cryptography;
using Npgsql;
using PostgresColumnMigrationTest.Data;

namespace PostgresColumnMigrationTest.Seeding;

/// <summary>
/// Confirms the seed landed byte-for-byte. Content is regenerated from
/// <see cref="ContentGenerator"/> and compared by MD5 against what Postgres actually stored,
/// so a truncated or mangled bytea round-trip cannot pass unnoticed.
/// </summary>
public static class SeedVerifier
{
    private const int SampleSize = 10;

    public static async Task<bool> VerifyAsync(int expectedRows, int expectedContentSize, CancellationToken ct = default)
    {
        await using var connection = new NpgsqlConnection(AppDbContext.ConnectionString);
        await connection.OpenAsync(ct);

        Console.WriteLine();
        Console.WriteLine("Verification");

        var ok = true;

        const string aggregateSql = """
            SELECT count(*), count(DISTINCT "ID"), coalesce(min("ID"), 0), coalesce(max("ID"), 0),
                   coalesce(min(length("Content")), 0), coalesce(max(length("Content")), 0),
                   count(*) FILTER (WHERE "Name" IS NULL OR "Name" = '')
            FROM "DocumentsOld";
            """;

        await using (var command = new NpgsqlCommand(aggregateSql, connection))
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            await reader.ReadAsync(ct);
            var rows = reader.GetInt64(0);
            var distinctIds = reader.GetInt64(1);
            var minId = reader.GetInt32(2);
            var maxId = reader.GetInt32(3);
            var minLength = reader.GetInt32(4);
            var maxLength = reader.GetInt32(5);
            var emptyNames = reader.GetInt64(6);

            ok &= Check("row count", rows == expectedRows, $"{rows:N0} (expected {expectedRows:N0})");
            ok &= Check("ID range", minId == 1 && maxId == expectedRows && distinctIds == rows,
                $"{minId}..{maxId}, {distinctIds:N0} distinct");
            ok &= Check("content size", minLength == expectedContentSize && maxLength == expectedContentSize,
                $"min {minLength:N0} B, max {maxLength:N0} B (expected {expectedContentSize:N0} B)");
            ok &= Check("names populated", emptyNames == 0, $"{emptyNames:N0} empty");
        }

        var step = Math.Max(1, expectedRows / SampleSize);
        var sampleIds = Enumerable.Range(0, SampleSize).Select(i => 1 + i * step).Where(id => id <= expectedRows).ToArray();
        var mismatches = 0;

        await using (var command = new NpgsqlCommand(
            """SELECT "ID", md5("Content") FROM "DocumentsOld" WHERE "ID" = ANY(@ids) ORDER BY "ID";""", connection))
        {
            command.Parameters.AddWithValue("ids", sampleIds);
            await using var reader = await command.ExecuteReaderAsync(ct);

            var seen = 0;
            while (await reader.ReadAsync(ct))
            {
                seen++;
                var id = reader.GetInt32(0);
                var stored = reader.GetString(1);
                var expected = Convert.ToHexStringLower(
                    MD5.HashData(ContentGenerator.Create(id, expectedContentSize)));

                if (!string.Equals(stored, expected, StringComparison.Ordinal))
                {
                    mismatches++;
                    Console.WriteLine($"    ID {id}: stored {stored}, expected {expected}");
                }
            }

            ok &= Check($"content MD5 ({sampleIds.Length} sampled)",
                mismatches == 0 && seen == sampleIds.Length,
                mismatches == 0 ? $"{seen} match" : $"{mismatches} mismatch(es)");
        }

        return ok;
    }

    private static bool Check(string label, bool passed, string detail)
    {
        Console.WriteLine($"  [{(passed ? "PASS" : "FAIL")}] {label,-28} {detail}");
        return passed;
    }
}
