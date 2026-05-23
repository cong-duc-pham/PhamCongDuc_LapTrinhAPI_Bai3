namespace FacebookPageAPI.Services
{
    /// <summary>
    /// CƠ CHẾ 3: IDEMPOTENT KAFKA CONSUMER
    ///
    /// Đảm bảo mỗi event chỉ được xử lý đúng một lần, dù Kafka giao message nhiều lần.
    ///
    /// Nguyên lý:
    ///   - Mỗi event có EventId (= command_id) duy nhất trong Header
    ///   - Trước khi xử lý, kiểm tra EventId đã tồn tại trong store chưa
    ///   - Nếu đã xử lý → bỏ qua (log warning), không gửi reply lần 2
    ///   - Nếu chưa → đánh dấu và tiến hành xử lý
    ///
    /// Ví dụ kiểm chứng:
    ///   - Gửi cùng EventId 2 lần → lần 2 bị skip
    ///   - POST /api/test/duplicate-event để demo
    /// </summary>
    public class IdempotencyService
    {
        private readonly ILogger<IdempotencyService> _logger;

        // In-memory store: eventId → thời điểm xử lý
        // Trong production: dùng Redis hoặc Database
        private readonly Dictionary<string, DateTime> _processedIds = new();
        private readonly object _lock = new();

        // Thống kê
        private int _totalDuplicatesBlocked = 0;

        // Giữ record trong 24h để tránh xử lý lại
        private const int RetentionHours = 24;

        public IdempotencyService(ILogger<IdempotencyService> logger)
        {
            _logger = logger;
        }

        /// <summary>
        /// Kiểm tra và đánh dấu eventId đã xử lý.
        ///
        /// Trả về:
        ///   - true  → event CHƯA được xử lý → tiến hành xử lý
        ///   - false → event ĐÃ được xử lý   → bỏ qua (duplicate)
        /// </summary>
        public bool TryMarkAsProcessed(string eventId)
        {
            lock (_lock)
            {
                // Dọn dẹp các record cũ hơn 24h
                CleanupExpiredRecords();

                if (_processedIds.ContainsKey(eventId))
                {
                    _totalDuplicatesBlocked++;
                    _logger.LogWarning(
                        "[Idempotency] ⚠️  DUPLICATE DETECTED! EventId={EventId} đã được xử lý lúc {Time} → BỎ QUA, không gửi reply lần 2",
                        eventId, _processedIds[eventId].ToString("HH:mm:ss UTC"));
                    return false;
                }

                // Đánh dấu là đã xử lý
                _processedIds[eventId] = DateTime.UtcNow;
                _logger.LogDebug("[Idempotency] ✅ EventId={EventId} lần đầu xử lý → ghi nhận", eventId);
                return true;
            }
        }

        /// <summary>Kiểm tra xem eventId đã được xử lý chưa (không đánh dấu)</summary>
        public bool IsAlreadyProcessed(string eventId)
        {
            lock (_lock)
            {
                return _processedIds.ContainsKey(eventId);
            }
        }

        /// <summary>Thống kê idempotency</summary>
        public IdempotencyStats GetStats()
        {
            lock (_lock)
            {
                return new IdempotencyStats
                {
                    TotalTrackedIds = _processedIds.Count,
                    TotalDuplicatesBlocked = _totalDuplicatesBlocked,
                    OldestRecord = _processedIds.Values.Any()
                        ? _processedIds.Values.Min()
                        : null,
                    NewestRecord = _processedIds.Values.Any()
                        ? _processedIds.Values.Max()
                        : null
                };
            }
        }

        // Xóa các record cũ để tránh memory leak
        private void CleanupExpiredRecords()
        {
            var cutoff = DateTime.UtcNow.AddHours(-RetentionHours);
            var expiredKeys = _processedIds
                .Where(kv => kv.Value < cutoff)
                .Select(kv => kv.Key)
                .ToList();

            foreach (var key in expiredKeys)
                _processedIds.Remove(key);

            if (expiredKeys.Count > 0)
                _logger.LogDebug("[Idempotency] Đã dọn dẹp {Count} record cũ hơn {Hours}h", expiredKeys.Count, RetentionHours);
        }
    }

    public class IdempotencyStats
    {
        public int TotalTrackedIds { get; set; }
        public int TotalDuplicatesBlocked { get; set; }
        public DateTime? OldestRecord { get; set; }
        public DateTime? NewestRecord { get; set; }
    }
}
