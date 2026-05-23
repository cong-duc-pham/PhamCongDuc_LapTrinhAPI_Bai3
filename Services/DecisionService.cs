using FacebookPageAPI.Models;
using Newtonsoft.Json;

namespace FacebookPageAPI.Services
{
    /// <summary>
    /// Ra quyết định tự động + gọi Facebook API với Retry và Circuit Breaker.
    ///
    /// Luồng tự động hóa:
    ///   Tích cực (positive) → Cảm ơn người dùng
    ///   Tiêu cực (negative) → Xin lỗi người dùng
    ///   Spam               → Ẩn bình luận
    ///
    /// Bảo vệ gọi Facebook API bằng:
    ///   - RetryService: thử lại 3 lần với backoff 1s→2s→4s
    ///   - CircuitBreakerService: ngắt mạch sau 5 lỗi liên tiếp
    ///   - Sau retry thất bại → DeadLetterQueueService
    /// </summary>
    public class DecisionService
    {
        private readonly ILogger<DecisionService> _logger;
        private readonly DeadLetterQueueService _dlqService;
        private readonly RetryService _retryService;
        private readonly CircuitBreakerService _circuitBreaker;
        private readonly HttpClient _httpClient;
        private readonly string _pageAccessToken;

        private const string FacebookCircuit = "facebook-api";

        // Hàng chờ review thủ công
        private static readonly List<ManualReviewItem> _manualReviewQueue = new();
        private static readonly object _lock = new();

        public DecisionService(
            ILogger<DecisionService> logger,
            DeadLetterQueueService dlqService,
            RetryService retryService,
            CircuitBreakerService circuitBreaker,
            IHttpClientFactory httpClientFactory,
            IConfiguration config)
        {
            _logger         = logger;
            _dlqService     = dlqService;
            _retryService   = retryService;
            _circuitBreaker = circuitBreaker;
            _httpClient     = httpClientFactory.CreateClient("facebook");
            _pageAccessToken = config["FacebookConfig:AccessToken"] ?? string.Empty;
        }

        /// <summary>
        /// Thực thi quyết định tự động dựa trên kết quả spam + AI sentiment.
        /// </summary>
        public async Task<string> ExecuteDecisionAsync(
            NormalizedEvent ev,
            AiAnalysisResult spamResult,
            AiAnalysisResult aiResult)
        {
            var commentId = ev.Body.CommentId;
            var senderId  = ev.Body.SenderId;

            _logger.LogInformation(
                "[Decision] EventId={EventId} | Sentiment={Sentiment} | Intent={Intent} | SpamLevel={Spam}",
                ev.Header.EventId, aiResult.Sentiment, aiResult.Intent, spamResult.SpamLevel);

            // === CASE 1: Spam độc hại / scam ===
            if (spamResult.SpamLevel == SpamLevel.Malicious)
            {
                _logger.LogWarning("[Decision] 🚫 MALICIOUS SPAM → Ẩn comment + review thủ công. CommentId={Id}", commentId);
                await TryHideCommentAsync(ev, "Nội dung độc hại / scam");
                PushToManualReviewQueue(ev, spamResult, "Scam/Bot - cần review thủ công");
                return "HIDDEN_MALICIOUS_SPAM";
            }

            // === CASE 2: Spam lặp lại ===
            if (spamResult.SpamLevel == SpamLevel.Repeated)
            {
                _logger.LogWarning("[Decision] 🔁 REPEATED SPAM → Ẩn comment + blacklist {SenderId}", senderId);
                await TryHideCommentAsync(ev, "Lặp lại nội dung spam");
                return "HIDDEN_BLACKLISTED";
            }

            // === CASE 3: Spam nhẹ (link) ===
            if (spamResult.SpamLevel == SpamLevel.Mild)
            {
                _logger.LogInformation("[Decision] 🔗 MILD SPAM → Ẩn comment. CommentId={Id}", commentId);
                await TryHideCommentAsync(ev, "Chứa link đáng ngờ");
                return "HIDDEN_MILD_SPAM";
            }

            // === CASE 4: Không spam → Auto-reply theo sentiment/intent ===
            var replyMessage = BuildAutoReply(aiResult.Intent, aiResult.Sentiment, ev.Body.SenderName);

            _logger.LogInformation(
                "[Decision] 💬 Gửi auto-reply (Sentiment={S}, Intent={I}): \"{Reply}\"",
                aiResult.Sentiment, aiResult.Intent, replyMessage);

            await TrySendReplyAsync(ev, replyMessage);
            return $"REPLIED_{aiResult.Sentiment.ToUpper()}_{aiResult.Intent.ToUpper()}";
        }

        // ──────────────────────────────────────────────────────────
        // Ẩn comment qua Facebook Graph API (với Retry + CB)
        // ──────────────────────────────────────────────────────────
        private async Task TryHideCommentAsync(NormalizedEvent ev, string reason)
        {
            if (string.IsNullOrEmpty(ev.Body.CommentId)) return;

            try
            {
                // Wrap bằng Circuit Breaker, bên trong dùng Retry
                await _circuitBreaker.ExecuteAsync(FacebookCircuit, async () =>
                {
                    await _retryService.ExecuteAsync(
                        $"HideComment:{ev.Body.CommentId}",
                        async () =>
                        {
                            var url = $"https://graph.facebook.com/v21.0/{ev.Body.CommentId}";
                            var content = new FormUrlEncodedContent(new Dictionary<string, string>
                            {
                                { "is_hidden", "true" },
                                { "access_token", _pageAccessToken }
                            });

                            var response = await _httpClient.PostAsync(url, content);

                            if (!response.IsSuccessStatusCode)
                            {
                                var resultText = await response.Content.ReadAsStringAsync();

                                // Lỗi 401/400 → không nên retry
                                if ((int)response.StatusCode == 401 || (int)response.StatusCode == 400)
                                    throw new InvalidOperationException($"Lỗi không thể retry: HTTP {(int)response.StatusCode} - {resultText}");

                                // Lỗi 5xx → retry được
                                throw new HttpRequestException($"HTTP {(int)response.StatusCode}: {resultText}");
                            }

                            _logger.LogInformation("[Facebook] ✅ Đã ẩn comment {CommentId}. Lý do: {Reason}", ev.Body.CommentId, reason);
                        },
                        IsRetryableHttpError);
                });
            }
            catch (RetryExhaustedException rex)
            {
                _logger.LogError("[Decision] ❌ HideComment thất bại sau {N} lần retry → vào DLQ", rex.AttemptCount);
                await _dlqService.PublishAsync(ev, "HIDE_COMMENT_FAILED", rex.Message, rex.AttemptCount);
            }
            catch (CircuitBreakerOpenException cbEx)
            {
                _logger.LogWarning("[Decision] ⚡ Circuit Breaker OPEN khi ẩn comment → vào DLQ ngay. {Msg}", cbEx.Message);
                await _dlqService.PublishAsync(ev, "CIRCUIT_BREAKER_OPEN", cbEx.Message, 0);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "[Decision] Exception khi ẩn comment {CommentId}", ev.Body.CommentId);
                await _dlqService.PublishAsync(ev, "HIDE_EXCEPTION", ex.Message, 0);
            }
        }

        // ──────────────────────────────────────────────────────────
        // Gửi auto-reply (với Retry + CB)
        // ──────────────────────────────────────────────────────────
        private async Task TrySendReplyAsync(NormalizedEvent ev, string replyMessage)
        {
            if (string.IsNullOrEmpty(ev.Body.CommentId))
            {
                _logger.LogWarning("[Decision] Không có CommentId → bỏ qua auto-reply");
                return;
            }

            try
            {
                await _circuitBreaker.ExecuteAsync(FacebookCircuit, async () =>
                {
                    await _retryService.ExecuteAsync(
                        $"SendReply:{ev.Body.CommentId}",
                        async () =>
                        {
                            var url = $"https://graph.facebook.com/v21.0/{ev.Body.CommentId}/comments";
                            var content = new FormUrlEncodedContent(new Dictionary<string, string>
                            {
                                { "message", replyMessage },
                                { "access_token", _pageAccessToken }
                            });

                            var response = await _httpClient.PostAsync(url, content);

                            if (!response.IsSuccessStatusCode)
                            {
                                var resultText = await response.Content.ReadAsStringAsync();

                                if ((int)response.StatusCode == 401 || (int)response.StatusCode == 400)
                                    throw new InvalidOperationException($"Lỗi không thể retry: HTTP {(int)response.StatusCode} - {resultText}");

                                throw new HttpRequestException($"HTTP {(int)response.StatusCode}: {resultText}");
                            }

                            _logger.LogInformation("[Facebook] ✅ Auto-reply thành công cho comment {CommentId}", ev.Body.CommentId);
                        },
                        IsRetryableHttpError);
                });
            }
            catch (RetryExhaustedException rex)
            {
                _logger.LogError("[Decision] ❌ SendReply thất bại sau {N} lần retry → vào DLQ", rex.AttemptCount);
                await _dlqService.PublishAsync(ev, "SEND_REPLY_FAILED", rex.Message, rex.AttemptCount);
            }
            catch (CircuitBreakerOpenException cbEx)
            {
                _logger.LogWarning("[Decision] ⚡ Circuit Breaker OPEN khi gửi reply → vào DLQ ngay. {Msg}", cbEx.Message);
                await _dlqService.PublishAsync(ev, "CIRCUIT_BREAKER_OPEN", cbEx.Message, 0);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "[Decision] Exception khi reply comment {CommentId}", ev.Body.CommentId);
                await _dlqService.PublishAsync(ev, "SEND_EXCEPTION", ex.Message, 0);
            }
        }

        // ──────────────────────────────────────────────────────────
        // Xây dựng nội dung auto-reply theo Sentiment + Intent
        // ──────────────────────────────────────────────────────────
        private static string BuildAutoReply(string intent, string sentiment, string? senderName)
        {
            var name = !string.IsNullOrEmpty(senderName) ? $"{senderName} " : "bạn ";

            // Ưu tiên theo intent trước, sentiment sau
            return intent switch
            {
                // TÍCH CỰC → Cảm ơn
                "khen" =>
                    $"Cảm ơn {name}rất nhiều! Sự ủng hộ của bạn là động lực lớn cho shop ❤️ Hẹn gặp lại bạn nhé!",

                // TIÊU CỰC → Xin lỗi
                "khieu_nai" =>
                    $"Rất xin lỗi {name}vì trải nghiệm chưa tốt! 😔 Shop sẽ kiểm tra và liên hệ lại với bạn trong thời gian sớm nhất để hỗ trợ.",

                // Hỏi giá → Hướng dẫn
                "hoi_gia" =>
                    $"Cảm ơn {name}đã quan tâm! 😊 Để biết giá chi tiết, bạn vui lòng nhắn tin inbox cho shop hoặc gọi hotline nhé!",

                // Hỏi thông tin → Hướng dẫn
                "hoi_thong_tin" =>
                    $"Cảm ơn {name}đã hỏi! 😊 Bạn có thể nhắn tin trực tiếp cho shop để được tư vấn chi tiết và nhanh nhất nhé!",

                // Chào hỏi → Chào lại
                "chat_chat" =>
                    $"Chào {name}! 👋 Cảm ơn đã ghé thăm shop. Nếu cần hỗ trợ gì bạn cứ nhắn tin nhé!",

                // Dựa vào sentiment khi intent không rõ
                _ => sentiment switch
                {
                    "positive" =>
                        $"Cảm ơn {name}đã ủng hộ shop! ❤️ Bình luận của bạn là nguồn động viên tuyệt vời cho chúng tôi!",
                    "negative" =>
                        $"Rất xin lỗi {name}vì trải nghiệm chưa tốt! 😔 Bên mình sẽ kiểm tra ngay và phản hồi lại bạn sớm nhất có thể.",
                    _ =>
                        $"Cảm ơn {name}đã bình luận! 😊 Rất vui được giao lưu cùng bạn. Nếu cần hỗ trợ thì nhắn tin nhé!"
                }
            };
        }

        // Hàm kiểm tra lỗi có thể retry
        private static bool IsRetryableHttpError(Exception ex)
        {
            return ex is HttpRequestException || ex is TaskCanceledException;
        }

        private void PushToManualReviewQueue(NormalizedEvent ev, AiAnalysisResult spamResult, string reason)
        {
            lock (_lock)
            {
                _manualReviewQueue.Add(new ManualReviewItem
                {
                    EventId   = ev.Header.EventId,
                    CommentId = ev.Body.CommentId ?? string.Empty,
                    SenderId  = ev.Body.SenderId,
                    Message   = ev.Body.Message,
                    Reason    = reason,
                    SpamLevel = spamResult.SpamLevel.ToString(),
                    CreatedAt = DateTime.UtcNow
                });
            }
            _logger.LogWarning("[ManualReview] Đã đẩy event {EventId} vào hàng review thủ công. Lý do: {Reason}",
                ev.Header.EventId, reason);
        }

        public List<ManualReviewItem> GetManualReviewQueue()
        {
            lock (_lock) { return new List<ManualReviewItem>(_manualReviewQueue); }
        }
    }

    public class ManualReviewItem
    {
        public string EventId   { get; set; } = string.Empty;
        public string CommentId { get; set; } = string.Empty;
        public string? SenderId { get; set; }
        public string? Message  { get; set; }
        public string Reason    { get; set; } = string.Empty;
        public string SpamLevel { get; set; } = string.Empty;
        public DateTime CreatedAt { get; set; }
    }
}
