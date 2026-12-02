using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Producer;
using Producer.Models;

var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
{
    Args = args,
    ContentRootPath = AppContext.BaseDirectory
});

var connectionString = builder.Configuration.GetConnectionString("Postgres")
    ?? throw new InvalidOperationException("Missing ConnectionStrings:Postgres configuration.");

var replay = args.Contains("--replay", StringComparer.OrdinalIgnoreCase);

builder.Services
    .AddOptions<ProducerOptions>()
    .BindConfiguration("Producer")
    .PostConfigure(opts => opts.ReplayOnStartup = replay)
    .Validate(
        static opts => !string.IsNullOrWhiteSpace(opts.BootstrapServers) && !string.IsNullOrWhiteSpace(opts.Topic),
        "Producer:BootstrapServers and Producer:Topic must be configured in appsettings.json.")
    .ValidateOnStart();

builder.Services.AddDbContextFactory<ReferralDbContext>(options => options.UseNpgsql(connectionString));
builder.Services.AddHostedService<ReferralSyncWorker>();

await builder.Build().RunAsync();
