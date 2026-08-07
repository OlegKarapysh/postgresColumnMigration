namespace PostgresColumnMigrationTest.Backfill;

public sealed record ContentBackfillStats
{
    public int Migrated { get; init; }

    /// <summary>Rows whose advisory lock was held by someone else; retried on a later pass.</summary>
    public int SkippedLocked { get; init; }

    /// <summary>Rows already migrated by another worker between the batch scan and the lock.</summary>
    public int AlreadyMigrated { get; init; }

    /// <summary>Rows deleted between the batch scan and the copy.</summary>
    public int Vanished { get; init; }

    public int Failed { get; init; }

    public int Batches { get; init; }

    public int Passes { get; init; }

    /// <summary>Rows still not migrated once the run finished. Must be 0 before cut-over.</summary>
    public int Remaining { get; init; }

    /// <summary>Migrated rows whose copied content does not match the source. Must always be 0.</summary>
    public int Mismatched { get; init; }

    public TimeSpan Elapsed { get; init; }

    public bool IsComplete => Remaining == 0 && Failed == 0 && Mismatched == 0;

    public void Print()
    {
        Console.WriteLine();
        Console.WriteLine("Backfill result");
        Console.WriteLine($"  migrated           {Migrated,10:N0}");
        Console.WriteLine($"  skipped (locked)   {SkippedLocked,10:N0}");
        Console.WriteLine($"  already migrated   {AlreadyMigrated,10:N0}");
        Console.WriteLine($"  vanished           {Vanished,10:N0}");
        Console.WriteLine($"  failed             {Failed,10:N0}");
        Console.WriteLine($"  batches / passes   {Batches,10:N0} / {Passes}");
        Console.WriteLine($"  elapsed            {Elapsed.TotalSeconds,10:F1}s");
        Console.WriteLine($"  remaining          {Remaining,10:N0}");
        Console.WriteLine($"  content mismatches {Mismatched,10:N0}");
    }
}
