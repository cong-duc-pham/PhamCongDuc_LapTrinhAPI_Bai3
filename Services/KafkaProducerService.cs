using Confluent.Kafka;
using FacebookPageAPI.Models;
using Newtonsoft.Json;

namespace FacebookPageAPI.Services
{
    public class KafkaProducerService
    {
        private readonly ILogger<KafkaProducerService> _logger;
        private readonly ProducerConfig _producerConfig;
        private const string RawEventsTopic = "raw_events";

        public KafkaProducerService(ILogger<KafkaProducerService> logger, IConfiguration config)
        {
            _logger = logger;
            _producerConfig = new ProducerConfig
            {
                BootstrapServers = config["KafkaConfig:BootstrapServers"] ?? "localhost:9092",
                Acks = Acks.All
            };
        }

        public async Task<DeliveryResult<Null, string>> PublishRawEventAsync(NormalizedEvent ev)
        {
            var payload = JsonConvert.SerializeObject(ev, Formatting.None);

            using var producer = new ProducerBuilder<Null, string>(_producerConfig).Build();
            var result = await producer.ProduceAsync(RawEventsTopic, new Message<Null, string>
            {
                Value = payload
            });

            _logger.LogInformation(
                "[KafkaProducer] Published EventId={EventId} to {Topic} partition={Partition} offset={Offset}",
                ev.Header.EventId,
                RawEventsTopic,
                result.Partition.Value,
                result.Offset.Value);

            return result;
        }
    }
}
