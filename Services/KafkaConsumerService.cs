using Confluent.Kafka;
using FacebookPageAPI.Models;
using Newtonsoft.Json;

namespace FacebookPageAPI.Services
{
    public class KafkaConsumerService : BackgroundService
    {
        private readonly ILogger<KafkaConsumerService> _logger;
        private readonly IServiceScopeFactory _scopeFactory;
        private readonly ConsumerConfig _consumerConfig;
        private const string RawEventsTopic = "raw_events";

        public KafkaConsumerService(
            ILogger<KafkaConsumerService> logger,
            IServiceScopeFactory scopeFactory,
            IConfiguration config)
        {
            _logger = logger;
            _scopeFactory = scopeFactory;
            _consumerConfig = new ConsumerConfig
            {
                BootstrapServers = config["KafkaConfig:BootstrapServers"] ?? "localhost:9092",
                GroupId = "facebook-page-sentiment-ai",
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = false
            };
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            await Task.Yield();

            try
            {
                using var consumer = new ConsumerBuilder<Ignore, string>(_consumerConfig).Build();
                consumer.Subscribe(RawEventsTopic);
                _logger.LogInformation("[Kafka] Listening topic {Topic}", RawEventsTopic);

                while (!stoppingToken.IsCancellationRequested)
                {
                    try
                    {
                        var result = consumer.Consume(stoppingToken);
                        var ev = JsonConvert.DeserializeObject<NormalizedEvent>(result.Message.Value);

                        if (ev == null)
                        {
                            _logger.LogWarning("[Kafka] Skip invalid message at offset {Offset}", result.Offset.Value);
                            consumer.Commit(result);
                            continue;
                        }

                        using var scope = _scopeFactory.CreateScope();
                        var processor = scope.ServiceProvider.GetRequiredService<EventProcessingService>();
                        await processor.ProcessAsync(ev);

                        consumer.Commit(result);
                    }
                    catch (ConsumeException ex)
                    {
                        _logger.LogError(ex, "[Kafka] Consume error");
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                        break;
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "[Kafka] Error while processing message");
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "[Kafka] Consumer stopped. Check KafkaConfig:BootstrapServers or broker status.");
            }
        }
    }
}
