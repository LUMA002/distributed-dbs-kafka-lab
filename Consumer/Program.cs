using Consumer;
using Consumer.Models;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using MongoDB.Driver;

var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
{
    Args = args,
    ContentRootPath = AppContext.BaseDirectory
});

builder.Services
    .AddOptions<ConsumerOptions>()
    .BindConfiguration("Consumer")
    .Validate(
        static opts =>
            !string.IsNullOrWhiteSpace(opts.BootstrapServers) &&
            !string.IsNullOrWhiteSpace(opts.Topic) &&
            !string.IsNullOrWhiteSpace(opts.GroupId) &&
            !string.IsNullOrWhiteSpace(opts.MongoConnectionString) &&
            !string.IsNullOrWhiteSpace(opts.MongoDatabase) &&
            !string.IsNullOrWhiteSpace(opts.MongoCollection),
        "Consumer Kafka and MongoDB settings must be configured in appsettings.json.")
    .ValidateOnStart();

builder.Services.AddSingleton<IMongoClient>(static sp =>
{
    var opts = sp.GetRequiredService<IOptions<ConsumerOptions>>().Value;
    return new MongoClient(opts.MongoConnectionString);
});

builder.Services.AddSingleton<IMongoCollection<ReferralDocument>>(static sp =>
{
    var opts = sp.GetRequiredService<IOptions<ConsumerOptions>>().Value;
    var client = sp.GetRequiredService<IMongoClient>();
    return client.GetDatabase(opts.MongoDatabase).GetCollection<ReferralDocument>(opts.MongoCollection);
});

builder.Services.AddHostedService<ReferralConsumerWorker>();

await builder.Build().RunAsync();
