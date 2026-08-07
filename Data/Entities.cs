namespace PostgresColumnMigrationTest.Data;

/// <summary>
/// The "wide" table: hot metadata (<see cref="Name"/>) stored alongside the heavy payload
/// (<see cref="Content"/>) that we later want to split out into <see cref="DocumentNew"/>.
/// </summary>
public class DocumentOld
{
    public int ID { get; set; }

    public string Name { get; set; } = null!;

    public byte[] Content { get; set; } = null!;

    /// <summary>
    /// Cut-over marker: true once <see cref="DocumentNew"/> holds the authoritative content and
    /// <see cref="Content"/> here is only kept as the rollback.
    ///
    /// It lives on this table, not on the child, because this is the row every reader and writer
    /// already has in hand — routing a read or a write must not require probing the other table
    /// first. It is also the only side that can be locked: "not migrated" is the case where no
    /// child row exists at all, and a row that does not exist cannot be locked.
    /// </summary>
    public bool IsMigrated { get; set; }

    /// <summary>Optional 1-to-1 child. Null means the content has not been copied across yet.</summary>
    public DocumentNew? New { get; set; }
}

/// <summary>
/// The target table for the heavy payload. Shares its primary key with
/// <see cref="DocumentOld"/> (PK is also the FK), so the relationship is 1-to-1
/// and optional from the parent side.
/// </summary>
public class DocumentNew
{
    public int ID { get; set; }

    public byte[] Content { get; set; } = null!;

    public DocumentOld Old { get; set; } = null!;
}
