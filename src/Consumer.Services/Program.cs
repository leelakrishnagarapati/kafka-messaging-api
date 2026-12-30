using Consumer.Services;
using Consumer.Services.Data;
using Consumer.Services.Kafka;
using Microsoft.EntityFrameworkCore;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddOptions<KafkaOptions>()
    .Bind(builder.Configuration.GetSection(KafkaOptions.SectionName))
    .ValidateDataAnnotations()
    .ValidateOnStart();

builder.Services.AddDbContext<MessagesDbContext>(o =>
    o.UseSqlServer(builder.Configuration.GetConnectionString("MessagesDb"),
        sql => sql.EnableRetryOnFailure()));
builder.Services.AddScoped<IMessageStore, SqlMessageStore>();
builder.Services.AddScoped<IMessageHandler, MessageHandler>();

// Order matters: migrate the database before the consumer starts.
builder.Services.AddHostedService<DatabaseMigrator>();
builder.Services.AddHostedService<MessageConsumerService>();

builder.Build().Run();
