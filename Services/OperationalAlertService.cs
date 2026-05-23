using FacebookPageAPI.Models;

namespace FacebookPageAPI.Services
{
    public class OperationalAlertService
    {
        private readonly ILogger<OperationalAlertService> _logger;
        private static readonly List<OperationalAlert> _alerts = new();
        private static readonly object _lock = new();

        public OperationalAlertService(ILogger<OperationalAlertService> logger)
        {
            _logger = logger;
        }

        public void RaiseDeadLetterAlert(DeadLetterMessage message)
        {
            var alert = new OperationalAlert
            {
                AlertName = "DeadLetterQueueMessage",
                Severity = "critical",
                Message = $"Event {message.OriginalEventId} was moved to dead_letter: {message.FailureType}",
                EventId = message.OriginalEventId,
                FailureType = message.FailureType,
                CreatedAt = DateTime.UtcNow
            };

            lock (_lock)
            {
                _alerts.Add(alert);
            }

            _logger.LogCritical(
                "[ALERT] {AlertName} severity={Severity} eventId={EventId} failureType={FailureType}",
                alert.AlertName, alert.Severity, alert.EventId, alert.FailureType);
        }

        public List<OperationalAlert> GetAll()
        {
            lock (_lock)
            {
                return _alerts.OrderByDescending(a => a.CreatedAt).ToList();
            }
        }
    }

    public class OperationalAlert
    {
        public string AlertName { get; set; } = string.Empty;
        public string Severity { get; set; } = string.Empty;
        public string Message { get; set; } = string.Empty;
        public string EventId { get; set; } = string.Empty;
        public string FailureType { get; set; } = string.Empty;
        public DateTime CreatedAt { get; set; }
    }
}
