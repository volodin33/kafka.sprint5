using KafkaApp.Configuration;
using KafkaApp.Serialization;
using KafkaApp.Services;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace KafkaApp.Extensions;

public static class KafkaHostingExtensions
{
    public static IHostApplicationBuilder AddKafkaServices(this IHostApplicationBuilder builder)
    {
        var configuration = builder.Configuration;

        var kafkaOptions = configuration.GetSection("Kafka").Get<KafkaOptions>()
            ?? new KafkaOptions();

        var producers = (configuration.GetSection("Producers").Get<List<ProducerOptions>>() ?? [])
            .Where(p => p.Enabled)
            .ToList();
        var consumers = (configuration.GetSection("Consumers").Get<List<ConsumerOptions>>() ?? [])
            .Where(c => c.Enabled)
            .ToList();

        kafkaOptions.LoadCredentials(producers.Count > 0, consumers.Count > 0);
        builder.Services.AddSingleton<SerializerRegistry>();

        if (producers.Count > 0)
        {
            builder.Services.AddSingleton<IHostedService>(sp =>
                new ProducersHostedService(
                    producers,
                    kafkaOptions,
                    sp.GetRequiredService<SerializerRegistry>(),
                    sp.GetRequiredService<ILogger<ProducersHostedService>>()));
        }

        if (consumers.Count > 0)
        {
            builder.Services.AddSingleton<IHostedService>(sp =>
                new ConsumersHostedService(
                    consumers,
                    kafkaOptions,
                    sp.GetRequiredService<SerializerRegistry>(),
                    sp.GetRequiredService<ILogger<ConsumersHostedService>>()));
        }

        return builder;
    }
}
