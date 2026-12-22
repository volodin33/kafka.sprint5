using Confluent.Kafka;
using KafkaApp.Configuration;
using KafkaApp.Messages;
using Microsoft.Extensions.Logging;

namespace KafkaApp.Services.ConsumerLoops;

/// <summary>
/// Последовательная обработка сообщений консюмером (ReadMode.Single)
/// </summary>
public sealed class SingleConsumerLoop(ILogger logger)
{
    public void Run(
        IConsumer<string, OrderMessage> consumer,
        ConsumerOptions options,
        CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var consumeResult = consumer.Consume(stoppingToken);

                logger.LogInformation(
                    "Consumer '{Name}' received {Topic}[{Partition}]@{Offset} Id={Id} Key={Key}",
                    options.Name,
                    consumeResult.Topic,
                    consumeResult.Partition.Value,
                    consumeResult.Offset.Value,
                    consumeResult.Message.Value.Id,
                    consumeResult.Message.Key);

                if (options.CommitMode == CommitMode.Manual)
                {
                    consumer.Commit(consumeResult);
                    logger.LogInformation(
                        "Consumer '{Name}' committed {Topic}[{Partition}]@{Offset}",
                        options.Name,
                        consumeResult.Topic,
                        consumeResult.Partition.Value,
                        consumeResult.Offset.Value);
                }
            }
            catch (ConsumeException ex) when (ex.Error.Code is not (ErrorCode.TopicAuthorizationFailed or ErrorCode.GroupAuthorizationFailed))
            {
                logger.LogError(ex,
                    "Consumer '{Name}' consume error: {Reason}",
                    options.Name, ex.Error.Reason);
            }
        }
    }
}
