using System.Buffers.Binary;

namespace PostgresColumnMigrationTest.Seeding;

/// <summary>
/// Deterministic payload generator: the bytes for a given (id, size) pair are always the same,
/// so a later backfill-verification pass can recompute the expected content instead of
/// trusting whatever ended up in the database.
///
/// Uses xorshift64 rather than <see cref="Random"/> so the output is stable across runtimes,
/// and produces incompressible bytes so pglz cannot shrink the payload away — the rows have to
/// actually cost 500 KB for the TOAST behaviour to be representative.
/// </summary>
public static class ContentGenerator
{
    public static byte[] Create(int id, int sizeBytes)
    {
        var buffer = new byte[sizeBytes];
        Fill(id, buffer);
        return buffer;
    }

    private static void Fill(int id, Span<byte> destination)
    {
        var state = (ulong)id * 0x9E3779B97F4A7C15UL + 0x123456789ABCDEF0UL;

        var offset = 0;
        while (offset + sizeof(ulong) <= destination.Length)
        {
            BinaryPrimitives.WriteUInt64LittleEndian(destination[offset..], NextState(ref state));
            offset += sizeof(ulong);
        }

        if (offset < destination.Length)
        {
            Span<byte> tail = stackalloc byte[sizeof(ulong)];
            BinaryPrimitives.WriteUInt64LittleEndian(tail, NextState(ref state));
            tail[..(destination.Length - offset)].CopyTo(destination[offset..]);
        }
    }

    private static ulong NextState(ref ulong state)
    {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        return state;
    }

    public static string CreateName(int id) => $"Document {id:D6}";
}
