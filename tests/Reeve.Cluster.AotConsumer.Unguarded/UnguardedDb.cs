using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace Reeve.Cluster.AotConsumer.Unguarded;

public class Flag
{
    public string Name { get; set; } = "";

    public bool Enabled { get; set; }
}

public sealed class UnguardedDb(DbContextOptions<UnguardedDb> options) : DbContext(options)
{
    public DbSet<Flag> Flags => Set<Flag>();

    protected override void OnModelCreating(ModelBuilder modelBuilder) =>
        modelBuilder.Entity<Flag>(e =>
        {
            e.ToTable("flag");
            e.HasKey(x => x.Name);
            e.Property(x => x.Name).HasColumnName("name");
            e.Property(x => x.Enabled).HasColumnName("enabled");
        });
}

public sealed class UnguardedDesignTimeFactory : IDesignTimeDbContextFactory<UnguardedDb>
{
    public UnguardedDb CreateDbContext(string[] args) =>
        new(new DbContextOptionsBuilder<UnguardedDb>().UseNpgsql("Host=aot-consumer-design-time.invalid;Database=none").Options);
}

public sealed class FlagQueries
{
    private readonly UnguardedDb db;

    public FlagQueries(UnguardedDb db) => this.db = db;

    public Task<int> ToggleAsync() =>
        db.Flags.Where(f => f.Name == "f").ExecuteUpdateAsync(u => u.SetProperty(f => f.Enabled, f => !f.Enabled));

    public async Task<bool> EnabledAsync() =>
        (await db.Flags.AsNoTracking().SingleAsync(f => f.Name == "f")).Enabled;
}
