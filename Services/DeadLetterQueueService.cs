using Confluent.Kafka;
using FacebookPageAPI.Models;
using Newtonsoft.Json;

namespace FacebookPageAPI.Services
{
    /// <summary>
    /// CƠ CHẾ 4: DEAD LETTER QUEUE (DLQ)
    ///
    /// Khi một message không thể xử lý được dù đã retry hết số lần cho phép,
    /// nó được publish vào Kafka topic "dead_letter" thay vì bị mất.
    ///
    /// Lợi ích:
    ///   - Không mất message quan trọng
    ///   - Có thể xử lý thủ công sau
    ///   - DlqMonitorService sẽ consume topic này và cảnh báo vận hành
    ///   - Prometheus/Alertmanager có thể phát hiện qua offset tăng
    ///
    /// Topic: "dead_letter"
    /// </summary>
    public class DeadLetterQueueService
    {
        private readonly ILogger<DeadLetterQueueService> _logger;
        private readonly OperationalAlertService _alertService;
        private readonly ProducerConfig _kafkaConfig;
        private const string DlqTopic = "dead_letter";

        // In-memory mirror để API có thể đọc được
        private static readonly List<DeadLetterMessage> _dlqMessages = new();
        private static readonly object _lock = new();

        public DeadLetterQueueService(
            ILogger<DeadLetterQueueService> logger,
            IConfiguration config,
            OperationalAlertService alertService)
        {
            _logger = logger;
            _alertService = alertService;
            _kafkaConfig = new ProducerConfig
            {
                BootstrapServers = config["KafkaConfig:BootstrapServers"] ?? "localhost:9092",
                Acks = Confluent.Kafka.Acks.All,  // Đảm bảo ghi xong mới trả về
            };
        }

        /// <summary>
        /// Publish một message thất bại vào Dead Letter Queue (Kafka topic "dead_letter").
        /// </summary>
        public async Task PublishAsync(
            NormalizedEvent ev,
            string failureType,
            string failureReason,
            int retryCount)
        {
            var dlqMessage = new DeadLetterMessage
            {
                OriginalEventId = ev.Header.EventId,
                OriginalTopic   = "raw_events",
                FailureType     = failureType,
                FailureReason   = failureReason,
                RetryCount      = retryCount,
                PublishedAt     = DateTime.UtcNow,
                OriginalPayload = JsonConvert.SerializeObject(ev),
                StudentId       = "6451071021"
            };

            var messageJson = JsonConvert.SerializeObject(dlqMessage, Formatting.None);

            try
            {
                using var producer = new ProducerBuilder<Null, string>(_kafkaConfig).Build();
                var result = await producer.ProduceAsync(DlqTopic, new Message<Null, string>
                {
                    Value = messageJson
                });

                _logger.LogCritical(
                    "🚨 [DLQ] Message đã vào Dead Letter Queue! EventId={EventId} | Lý do={Reason} | RetryCount={Retry} | Partition={P} | Offset={O}",
                    ev.Header.EventId, failureReason, retryCount,
                    result.Partition.Value, result.Offset.Value);
            }
            catch (Exception ex)
            {
                // Nếu không publish được vào Kafka DLQ, log và lưu in-memory
                _logger.LogCritical(
                    "💥 [DLQ] Không thể publish vào Kafka topic '{Topic}'! Lưu in-memory. EventId={EventId} | Error={Error}",
                    DlqTopic, ev.Header.EventId, ex.Message);
            }
            finally
            {
                // Luôn lưu in-memory để API có thể đọc
                lock (_lock)
                {
                    _dlqMessages.Add(dlqMessage);
                }

                _alertService.RaiseDeadLetterAlert(dlqMessage);
            }
        }

        /// <summary>Lấy tất cả DLQ messages (in-memory)</summary>
        public List<DeadLetterMessage> GetAll()
        {
            lock (_lock)
            {
                return _dlqMessages.OrderByDescending(m => m.PublishedAt).ToList();
            }
        }

        /// <summary>Thống kê DLQ</summary>
        public DlqStats GetStats()
        {
            lock (_lock)
            {
                return new DlqStats
                {
                    Total = _dlqMessages.Count,
                    ByType = _dlqMessages
                        .GroupBy(m => m.FailureType)
                        .ToDictionary(g => g.Key, g => g.Count()),
                    LastMessageAt = _dlqMessages.Any()
                        ? _dlqMessages.Max(m => m.PublishedAt)
                        : null
                };
            }
        }
    }

    public class DlqStats
    {
        public int Total { get; set; }
        public Dictionary<string, int> ByType { get; set; } = new();
        public DateTime? LastMessageAt { get; set; }
    }
}
