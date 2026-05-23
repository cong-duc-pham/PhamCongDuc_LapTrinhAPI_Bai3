using FacebookPageAPI.Models;

namespace FacebookPageAPI.Services
{
    /// <summary>
    /// CƠ CHẾ 1: RETRY với EXPONENTIAL BACKOFF
    ///
    /// Chiến lược retry khi gọi Facebook API hoặc dịch vụ ngoài:
    ///   - Lần 1 thất bại → chờ 1 giây rồi thử lại
    ///   - Lần 2 thất bại → chờ 2 giây rồi thử lại
    ///   - Lần 3 thất bại → chờ 4 giây rồi thử lại
    ///   - Sau 3 lần đều thất bại → ném RetryExhaustedException → vào DLQ
    ///
    /// PHÂN BIỆT lỗi tạm thời vs lỗi không thể khôi phục:
    ///   - Timeout / 5xx / Connection refused → CÓ THỂ retry
    ///   - 401 Unauthorized / 400 Bad Request → KHÔNG nên retry vô hạn
    ///   - CircuitBreakerOpenException → KHÔNG retry (breaker đang mở)
    /// </summary>
    public class RetryService
    {
        private readonly ILogger<RetryService> _logger;
        private readonly int _maxRetries;
        private readonly int _baseDelayMs;
        private readonly int _exponentialBase;

        public RetryService(ILogger<RetryService> logger, IConfiguration config)
        {
            _logger = logger;
            _maxRetries     = config.GetValue<int>("RetryConfig:MaxRetries", 3);
            _baseDelayMs    = config.GetValue<int>("RetryConfig:BaseDelayMs", 1000);
            _exponentialBase = config.GetValue<int>("RetryConfig:ExponentialBase", 2);
        }

        /// <summary>
        /// Thực thi operation với retry exponential backoff.
        /// Trả về kết quả nếu thành công; ném RetryExhaustedException nếu hết lần thử.
        /// </summary>
        public async Task<T> ExecuteAsync<T>(
            string operationName,
            Func<Task<T>> operation,
            Func<Exception, bool>? isRetryable = null)
        {
            isRetryable ??= DefaultIsRetryable;

            Exception? lastException = null;

            for (int attempt = 1; attempt <= _maxRetries + 1; attempt++)
            {
                try
                {
                    var result = await operation();

                    if (attempt > 1)
                        _logger.LogInformation("[Retry] '{Op}' thành công ở lần thử {Attempt}", operationName, attempt);

                    return result;
                }
                catch (CircuitBreakerOpenException)
                {
                    // Circuit breaker đang open → KHÔNG retry, ném thẳng lên
                    _logger.LogWarning("[Retry] '{Op}' bị chặn bởi Circuit Breaker → không retry", operationName);
                    throw;
                }
                catch (Exception ex) when (attempt <= _maxRetries && isRetryable(ex))
                {
                    lastException = ex;
                    var delayMs = (int)(_baseDelayMs * Math.Pow(_exponentialBase, attempt - 1));

                    _logger.LogWarning(
                        "[Retry] '{Op}' thất bại lần {Attempt}/{Max} (lỗi tạm thời: {Error}) → chờ {Delay}ms rồi thử lại",
                        operationName, attempt, _maxRetries + 1, ex.Message, delayMs);

                    await Task.Delay(delayMs);
                }
                catch (Exception ex) when (!isRetryable(ex))
                {
                    // Lỗi không thể khôi phục → KHÔNG retry
                    _logger.LogError(
                        "[Retry] '{Op}' gặp lỗi KHÔNG THỂ RETRY (lỗi nghiêm trọng: {Error}) → dừng ngay",
                        operationName, ex.Message);
                    throw;
                }
                catch (Exception ex)
                {
                    // Đã hết số lần retry
                    lastException = ex;
                    _logger.LogError(
                        "[Retry] '{Op}' thất bại lần cuối ({Attempt}/{Max}): {Error}",
                        operationName, attempt, _maxRetries + 1, ex.Message);
                }
            }

            // Hết số lần retry → ném exception để DLQ xử lý
            _logger.LogCritical(
                "[Retry] '{Op}' ĐÃ HẾT {Max} LẦN THỬ → chuyển vào Dead Letter Queue",
                operationName, _maxRetries + 1);

            throw new RetryExhaustedException(
                operationName, _maxRetries + 1, lastException);
        }

        /// <summary>Phiên bản không trả về giá trị</summary>
        public async Task ExecuteAsync(
            string operationName,
            Func<Task> operation,
            Func<Exception, bool>? isRetryable = null)
        {
            await ExecuteAsync<bool>(
                operationName,
                async () => { await operation(); return true; },
                isRetryable);
        }

        /// <summary>
        /// Phân loại lỗi tạm thời: có thể retry
        ///   - Timeout
        ///   - Lỗi kết nối mạng
        ///   - HTTP 5xx (server lỗi tạm thời)
        /// </summary>
        private static bool DefaultIsRetryable(Exception ex)
        {
            return ex switch
            {
                TaskCanceledException => true,         // Timeout
                HttpRequestException httpEx =>          // Lỗi mạng hoặc HTTP 5xx
                    httpEx.Message.Contains("timed out") ||
                    httpEx.Message.Contains("connection") ||
                    httpEx.Message.Contains("5") == true,
                IOException => true,                   // Lỗi I/O tạm thời
                _ => false
            };
        }
    }

    /// <summary>Exception khi retry đã hết lần thử</summary>
    public class RetryExhaustedException : Exception
    {
        public string OperationName { get; }
        public int AttemptCount { get; }

        public RetryExhaustedException(string operationName, int attemptCount, Exception? inner = null)
            : base($"'{operationName}' thất bại sau {attemptCount} lần thử", inner)
        {
            OperationName = operationName;
            AttemptCount  = attemptCount;
        }
    }

    /// <summary>Exception khi Circuit Breaker đang mở</summary>
    public class CircuitBreakerOpenException : Exception
    {
        public string CircuitName { get; }
        public CircuitBreakerOpenException(string circuitName)
            : base($"Circuit Breaker '{circuitName}' đang OPEN - không cho phép gọi")
        {
            CircuitName = circuitName;
        }
    }
}
