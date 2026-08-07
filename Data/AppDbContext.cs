using Microsoft.EntityFrameworkCore;

namespace PostgresColumnMigrationTest.Data;

public class AppDbContext : DbContext
{
    public const string ConnectionString =
        "Host=localhost;Port=5432;Database=TestDB;Username=postgres;Password=admin";

    public AppDbContext()
    {
    }

    public AppDbContext(DbContextOptions<AppDbContext> options) : base(options)
    {
    }

    public DbSet<DocumentOld> DocumentsOld => Set<DocumentOld>();

    public DbSet<DocumentNew> DocumentsNew => Set<DocumentNew>();

    protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
    {
        if (!optionsBuilder.IsConfigured)
        {
            optionsBuilder.UseNpgsql(ConnectionString, npgsql => npgsql.CommandTimeout(300));
        }
    }

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<DocumentOld>(entity =>
        {
            entity.ToTable("DocumentsOld");
            entity.HasKey(x => x.ID);
            entity.Property(x => x.ID).ValueGeneratedOnAdd();
            entity.Property(x => x.Name).IsRequired().HasMaxLength(200);
            entity.Property(x => x.Content).IsRequired();
            entity.Property(x => x.IsMigrated).IsRequired().HasDefaultValue(false);

            entity.HasOne(x => x.New)
                .WithOne(x => x.Old)
                .HasForeignKey<DocumentNew>(x => x.ID)
                .OnDelete(DeleteBehavior.Cascade);
        });

        modelBuilder.Entity<DocumentNew>(entity =>
        {
            entity.ToTable("DocumentsNew");
            entity.HasKey(x => x.ID);
            entity.Property(x => x.ID).ValueGeneratedNever();
            entity.Property(x => x.Content).IsRequired();
        });
    }
}
