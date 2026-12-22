using Confluent.Kafka;
using KafkaApp.Configuration;
using KafkaApp.Messages;
using Microsoft.Extensions.Logging;

namespace KafkaApp.Services.ConsumerLoops;

/// <summary>
/// Пакетная обработка сообщений консюмером (ReadMode.Batch).
/// </summary>
public sealed class BatchConsumerLoop(ILogger logger)
{
    public void Run(
        IConsumer<string, OrderMessage> consumer,
        ConsumerOptions options,
        CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            var batch = CollectBatch(consumer, options, stoppingToken);
            if (batch.Count > 0)
                FlushBatch(consumer, options, batch);
        }
    }

    private List<ConsumeResult<string, OrderMessage>> CollectBatch(
        IConsumer<string, OrderMessage> consumer,
        ConsumerOptions options,
        CancellationToken stoppingToken)
    {
        var batch = new List<ConsumeResult<string, OrderMessage>>(options.BatchSize);

        try
        {
            batch.Add(consumer.Consume(stoppingToken));
            var deadline = DateTime.UtcNow.AddMilliseconds(options.BatchTimeoutMs);

            while (batch.Count < options.BatchSize && !stoppingToken.IsCancellationRequested)
            {
                var remaining = deadline - DateTime.UtcNow;
                if (remaining <= TimeSpan.Zero)
                    break;

                // Poll in short intervals so Ctrl+C can interrupt a partially filled batch.
                var result = consumer.Consume(TimeSpan.FromMilliseconds(Math.Min(remaining.TotalMilliseconds, 250)));
                if (result is null)
                    continue;

                batch.Add(result);
            }
        }
        catch (ConsumeException ex) when (ex.Error.Code is not (ErrorCode.TopicAuthorizationFailed or ErrorCode.GroupAuthorizationFailed))
        {
            logger.LogError(ex, "Consumer '{Name}' consume error: {Reason}", options.Name, ex.Error.Reason);
        }

        return batch;
    }

    private void FlushBatch(
        IConsumer<string, OrderMessage> consumer,
        ConsumerOptions options,
        List<ConsumeResult<string, OrderMessage>> batch)
    {
        foreach (var r in batch)
            logger.LogInformation(
                "Consumer '{Name}' received {Topic}[{Partition}]@{Offset} Id={Id} Key={Key}",
                options.Name, r.Topic, r.Partition.Value, r.Offset.Value, r.Message.Value.Id, r.Message.Key);

        if (options.CommitMode == CommitMode.Manual)
        {
            consumer.Commit();
            logger.LogInformation("Consumer '{Name}' committed batch size: {Count}", options.Name, batch.Count);
        }
    }
}
