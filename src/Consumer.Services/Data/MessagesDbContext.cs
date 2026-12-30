using Microsoft.EntityFrameworkCore;

namespace Consumer.Services.Data;

public sealed class StoredMessage
{
    public long Id { get; set; }
    public Guid MessageId { get; set; }
    public string Sender { get; set; } = "";
    public string Content { get; set; } = "";
    public DateTimeOffset CreatedAtUtc { get; set; }
    public DateTimeOffset ReceivedAtUtc { get; set; }
    public string Topic { get; set; } = "";
    public int Partition { get; set; }
    public long Offset { get; set; }
}

public sealed class MessagesDbContext(DbContextOptions<MessagesDbContext> options) : DbContext(options)
{
    public DbSet<StoredMessage> Messages => Set<StoredMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<StoredMessage>(e =>
        {
            e.ToTable("KafkaMessages");
            e.Property(x => x.Sender).HasMaxLength(100).IsRequired();
            e.Property(x => x.Content).HasMaxLength(4000).IsRequired();
            e.Property(x => x.Topic).HasMaxLength(255).IsRequired();
            // Unique id makes redelivery (at-least-once) idempotent.
            e.HasIndex(x => x.MessageId).IsUnique();
            e.HasIndex(x => new { x.Topic, x.Partition, x.Offset });
        });
    }
}
