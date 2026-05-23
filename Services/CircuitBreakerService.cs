using FacebookPageAPI.Models;

namespace FacebookPageAPI.Services
{
    /// <summary>
    /// CƠ CHẾ 2: CIRCUIT BREAKER PATTERN
    ///
    /// Ngăn hệ thống tiếp tục gọi vào một dịch vụ đang lỗi liên tục.
    ///
    /// State machine:
    ///   ┌──────────────────────────────────────────────────────┐
    ///   │  CLOSED (hoạt động bình thường)                      │
    ///   │    ↓ 5 lỗi liên tiếp                                 │
    ///   │  OPEN (chặn mọi request, chờ 30 giây)                │
    ///   │    ↓ sau 30 giây                                      │
    ///   │  HALF-OPEN (cho 1 request thử)                       │
    ///   │    ↓ thành công → CLOSED                             │
    ///   │    ↓ thất bại  → OPEN (reset timer)                  │
    ///   └──────────────────────────────────────────────────────┘
    ///
    /// Có thể tạo nhiều circuit breaker độc lập (Facebook API, AI service, ...)
    /// thông qua GetOrCreate(name).
    /// </summary>
    public class CircuitBreakerService
    {
        private readonly ILogger<CircuitBreakerService> _logger;
        private readonly int _failureThreshold;
        private readonly TimeSpan _openDuration;

        // Lưu trữ các circuit breaker theo tên
        private readonly Dictionary<string, CircuitBreakerState> _breakers = new();
        private readonly object _lock = new();

        public CircuitBreakerService(ILogger<CircuitBreakerService> logger, IConfiguration config)
        {
            _logger = logger;
            _failureThreshold = config.GetValue<int>("CircuitBreakerConfig:FailureThreshold", 5);
            _openDuration = TimeSpan.FromSeconds(
                config.GetValue<int>("CircuitBreakerConfig:OpenDurationSeconds", 30));
        }

        /// <summary>
        /// Thực thi operation qua circuit breaker.
        /// Nếu breaker OPEN → ném CircuitBreakerOpenException ngay (không gọi operation).
        /// </summary>
        public async Task<T> ExecuteAsync<T>(string circuitName, Func<Task<T>> operation)
        {
            var state = GetOrCreate(circuitName);

            lock (_lock)
            {
                // Kiểm tra trạng thái
                if (state.CircuitState == CircuitState.Open)
                {
                    // Kiểm tra xem đã đến lúc chuyển Half-Open chưa
                    if (DateTime.UtcNow >= state.OpenedAt + _openDuration)
                    {
                        state.CircuitState = CircuitState.HalfOpen;
                        _logger.LogWarning(
                            "[CircuitBreaker] '{Name}': OPEN → HALF-OPEN (thử lại sau {Sec}s)",
                            circuitName, _openDuration.TotalSeconds);
                    }
                    else
                    {
                        var remaining = (state.OpenedAt + _openDuration - DateTime.UtcNow)?.TotalSeconds ?? 0;
                        _logger.LogWarning(
                            "[CircuitBreaker] '{Name}' đang OPEN - còn {Sec:F0}s nữa → CHẶN REQUEST",
                            circuitName, remaining);
                        state.Info.TotalCalls++;
                        throw new CircuitBreakerOpenException(circuitName);
                    }
                }
            }

            // Thực thi operation
            try
            {
                var result = await operation();
                OnSuccess(state, circuitName);
                return result;
            }
            catch (Exception ex)
            {
                OnFailure(state, circuitName, ex.Message);
                throw;
            }
        }

        /// <summary>Phiên bản không trả về giá trị</summary>
        public async Task ExecuteAsync(string circuitName, Func<Task> operation)
        {
            await ExecuteAsync<bool>(circuitName, async () =>
            {
                await operation();
                return true;
            });
        }

        /// <summary>Lấy thông tin trạng thái của một circuit breaker</summary>
        public CircuitBreakerInfo GetInfo(string circuitName)
        {
            lock (_lock)
            {
                return GetOrCreate(circuitName).Info;
            }
        }

        /// <summary>Lấy thông tin tất cả circuit breakers</summary>
        public List<CircuitBreakerInfo> GetAllInfo()
        {
            lock (_lock)
            {
                return _breakers.Values.Select(s => s.Info).ToList();
            }
        }

        // ──────────────────────────────────────────────
        // Private helpers
        // ──────────────────────────────────────────────

        private CircuitBreakerState GetOrCreate(string name)
        {
            lock (_lock)
            {
                if (!_breakers.TryGetValue(name, out var state))
                {
                    state = new CircuitBreakerState(name);
                    _breakers[name] = state;
                    _logger.LogInformation("[CircuitBreaker] Tạo mới breaker '{Name}' (threshold={T}, openDuration={D}s)",
                        name, _failureThreshold, _openDuration.TotalSeconds);
                }
                return state;
            }
        }

        private void OnSuccess(CircuitBreakerState state, string circuitName)
        {
            lock (_lock)
            {
                state.Info.TotalCalls++;
                state.Info.TotalSuccesses++;
                state.Info.LastUpdatedAt = DateTime.UtcNow;

                if (state.CircuitState == CircuitState.HalfOpen)
                {
                    // Half-Open thành công → đóng lại
                    state.CircuitState = CircuitState.Closed;
                    state.ConsecutiveFailures = 0;
                    state.Info.ConsecutiveFailures = 0;
                    state.Info.State = CircuitState.Closed;
                    _logger.LogInformation(
                        "[CircuitBreaker] '{Name}': HALF-OPEN → CLOSED ✅ (hệ thống đã ổn định)",
                        circuitName);
                }
                else if (state.CircuitState == CircuitState.Closed)
                {
                    state.ConsecutiveFailures = 0;
                    state.Info.ConsecutiveFailures = 0;
                }
            }
        }

        private void OnFailure(CircuitBreakerState state, string circuitName, string errorMessage)
        {
            lock (_lock)
            {
                state.Info.TotalCalls++;
                state.Info.TotalFailures++;
                state.ConsecutiveFailures++;
                state.Info.ConsecutiveFailures = state.ConsecutiveFailures;
                state.Info.LastUpdatedAt = DateTime.UtcNow;

                if (state.CircuitState == CircuitState.HalfOpen)
                {
                    // Half-Open thất bại → mở lại
                    state.CircuitState = CircuitState.Open;
                    state.OpenedAt = DateTime.UtcNow;
                    state.Info.State = CircuitState.Open;
                    state.Info.OpenedAt = state.OpenedAt;
                    state.Info.NextHalfOpenAt = state.OpenedAt + _openDuration;
                    _logger.LogError(
                        "[CircuitBreaker] '{Name}': HALF-OPEN → OPEN ❌ (thất bại trong giai đoạn thử lại: {Error})",
                        circuitName, errorMessage);
                }
                else if (state.CircuitState == CircuitState.Closed &&
                         state.ConsecutiveFailures >= _failureThreshold)
                {
                    // Đủ lỗi liên tiếp → mở mạch
                    state.CircuitState = CircuitState.Open;
                    state.OpenedAt = DateTime.UtcNow;
                    state.Info.State = CircuitState.Open;
                    state.Info.OpenedAt = state.OpenedAt;
                    state.Info.NextHalfOpenAt = state.OpenedAt + _openDuration;
                    _logger.LogCritical(
                        "[CircuitBreaker] '{Name}': CLOSED → OPEN 🔴 ({Count} lỗi liên tiếp ≥ ngưỡng {Threshold}) → chặn mọi request trong {Sec}s",
                        circuitName, state.ConsecutiveFailures, _failureThreshold, _openDuration.TotalSeconds);
                }
                else
                {
                    _logger.LogWarning(
                        "[CircuitBreaker] '{Name}': lỗi lần {Count}/{Threshold}: {Error}",
                        circuitName, state.ConsecutiveFailures, _failureThreshold, errorMessage);
                }
            }
        }

        // ──────────────────────────────────────────────
        // Internal state class
        // ──────────────────────────────────────────────
        private class CircuitBreakerState
        {
            public string Name { get; }
            public CircuitState CircuitState { get; set; } = CircuitState.Closed;
            public int ConsecutiveFailures { get; set; } = 0;
            public DateTime? OpenedAt { get; set; }
            public CircuitBreakerInfo Info { get; }

            public CircuitBreakerState(string name)
            {
                Name = name;
                Info = new CircuitBreakerInfo { Name = name, State = CircuitState.Closed };
            }
        }
    }
}
