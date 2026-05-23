using FacebookPageAPI.Models;

namespace FacebookPageAPI.Services
{
    public class EventProcessingService
    {
        private readonly ILogger<EventProcessingService> _logger;
        private readonly IdempotencyService _idempotencyService;
        private readonly AiAnalysisService _aiAnalysisService;
        private readonly DecisionService _decisionService;

        private static readonly List<EventStateRecord> _stateRecords = new();
        private static readonly object _lock = new();

        public EventProcessingService(
            ILogger<EventProcessingService> logger,
            IdempotencyService idempotencyService,
            AiAnalysisService aiAnalysisService,
            DecisionService decisionService)
        {
            _logger = logger;
            _idempotencyService = idempotencyService;
            _aiAnalysisService = aiAnalysisService;
            _decisionService = decisionService;
        }

        public async Task<EventProcessingResult> ProcessAsync(NormalizedEvent ev)
        {
            EnsureEventDefaults(ev);

            var record = new EventStateRecord
            {
                EventId = ev.Header.EventId,
                CommentId = ev.Body.CommentId ?? string.Empty,
                SenderId = ev.Body.SenderId,
                Message = ev.Body.Message,
                State = EventState.Received,
                ReceivedAt = DateTime.UtcNow
            };

            if (!_idempotencyService.TryMarkAsProcessed(ev.Header.EventId))
            {
                record.State = EventState.Skipped;
                record.FailureReason = "Duplicate command_id/event_id";
                SaveRecord(record);

                return new EventProcessingResult
                {
                    EventId = ev.Header.EventId,
                    State = EventState.Skipped.ToString(),
                    Action = "SKIPPED_DUPLICATE",
                    Reason = "EventId da duoc xu ly truoc do nen khong gui reply lan 2."
                };
            }

            Transition(record, EventState.Processing, "Start sentiment analysis");

            try
            {
                var analysis = await _aiAnalysisService.AnalyzeAsync(ev.Body.Message);
                record.Analysis = analysis;
                Transition(record, EventState.Processed, "AI analysis completed");

                var action = await _decisionService.ExecuteDecisionAsync(ev, analysis, analysis);

                if (action.StartsWith("HIDDEN", StringComparison.OrdinalIgnoreCase))
                    Transition(record, EventState.Hidden, action);
                else
                    Transition(record, EventState.Replied, action);

                record.ProcessedAt = DateTime.UtcNow;
                if (record.State == EventState.Replied)
                    record.RepliedAt = DateTime.UtcNow;

                SaveRecord(record);

                return new EventProcessingResult
                {
                    EventId = ev.Header.EventId,
                    Sentiment = analysis.Sentiment,
                    Intent = analysis.Intent,
                    Confidence = analysis.Confidence,
                    IsSpam = analysis.IsSpam,
                    SpamLevel = analysis.SpamLevel.ToString(),
                    State = record.State.ToString(),
                    Action = action,
                    AutoReply = BuildPreviewReply(analysis, ev.Body.SenderName),
                    Reason = ExplainDecision(analysis)
                };
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "[Pipeline] Failed to process EventId={EventId}", ev.Header.EventId);
                Transition(record, EventState.Failed, ex.Message);
                record.FailureReason = ex.Message;
                record.ProcessedAt = DateTime.UtcNow;
                SaveRecord(record);

                return new EventProcessingResult
                {
                    EventId = ev.Header.EventId,
                    State = EventState.Failed.ToString(),
                    Action = "FAILED",
                    Reason = ex.Message
                };
            }
        }

        public List<EventStateRecord> GetStateRecords()
        {
            lock (_lock)
            {
                return _stateRecords.OrderByDescending(r => r.ReceivedAt).ToList();
            }
        }

        private static void EnsureEventDefaults(NormalizedEvent ev)
        {
            if (string.IsNullOrWhiteSpace(ev.Header.EventId))
                ev.Header.EventId = Guid.NewGuid().ToString("N");

            if (string.IsNullOrWhiteSpace(ev.Header.Source))
                ev.Header.Source = "facebook-page";

            if (string.IsNullOrWhiteSpace(ev.Header.StudentId))
                ev.Header.StudentId = "6451071021";

            if (string.IsNullOrWhiteSpace(ev.Header.StudentName))
                ev.Header.StudentName = "Pham Cong Duc";

            if (ev.Header.Timestamp == default)
                ev.Header.Timestamp = DateTime.UtcNow;

            if (string.IsNullOrWhiteSpace(ev.Body.Type))
                ev.Body.Type = "comment";

            if (string.IsNullOrWhiteSpace(ev.Body.Action))
                ev.Body.Action = "created";
        }

        private static void Transition(EventStateRecord record, EventState newState, string note)
        {
            record.Transitions.Add(new EventStateTransition
            {
                FromState = record.State,
                ToState = newState,
                At = DateTime.UtcNow,
                Note = note
            });
            record.State = newState;
        }

        private static void SaveRecord(EventStateRecord record)
        {
            lock (_lock)
            {
                _stateRecords.Add(record);
            }
        }

        private static string ExplainDecision(AiAnalysisResult analysis)
        {
            if (analysis.IsSpam)
                return "Noi dung bi nhan dien spam/link la nen he thong an binh luan.";

            return analysis.Sentiment switch
            {
                "positive" => "Binh luan tich cuc nen he thong gui loi cam on.",
                "negative" => "Binh luan tieu cuc nen he thong gui loi xin loi va hua kiem tra.",
                _ => "Binh luan trung tinh nen he thong gui phan hoi ho tro chung."
            };
        }

        private static string BuildPreviewReply(AiAnalysisResult analysis, string? senderName)
        {
            var name = string.IsNullOrWhiteSpace(senderName) ? "ban" : senderName;

            if (analysis.IsSpam)
                return "Comment se bi an, khong gui auto-reply.";

            return analysis.Sentiment switch
            {
                "positive" => $"Cam on {name} da ung ho shop!",
                "negative" => $"Rat xin loi {name} vi trai nghiem chua tot, ben minh se kiem tra ngay.",
                _ => $"Cam on {name} da binh luan, shop se ho tro ban som nhat."
            };
        }
    }

    public class EventProcessingResult
    {
        public string EventId { get; set; } = string.Empty;
        public string Sentiment { get; set; } = string.Empty;
        public string Intent { get; set; } = string.Empty;
        public double Confidence { get; set; }
        public bool IsSpam { get; set; }
        public string SpamLevel { get; set; } = string.Empty;
        public string State { get; set; } = string.Empty;
        public string Action { get; set; } = string.Empty;
        public string AutoReply { get; set; } = string.Empty;
        public string Reason { get; set; } = string.Empty;
    }
}
