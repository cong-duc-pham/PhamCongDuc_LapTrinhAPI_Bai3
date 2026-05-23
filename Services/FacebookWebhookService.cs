using FacebookPageAPI.Models;
using Newtonsoft.Json.Linq;

namespace FacebookPageAPI.Services
{
    public class FacebookWebhookService
    {
        private readonly ILogger<FacebookWebhookService> _logger;
        private readonly KafkaProducerService _producerService;

        public FacebookWebhookService(
            ILogger<FacebookWebhookService> logger,
            KafkaProducerService producerService)
        {
            _logger = logger;
            _producerService = producerService;
        }

        public async Task<List<NormalizedEvent>> HandleWebhookAsync(string rawBody)
        {
            var events = ExtractEvents(rawBody);

            foreach (var ev in events)
            {
                await _producerService.PublishRawEventAsync(ev);
            }

            _logger.LogInformation("[FacebookWebhook] Received {Count} event(s) from Facebook", events.Count);
            return events;
        }

        private static List<NormalizedEvent> ExtractEvents(string rawBody)
        {
            var result = new List<NormalizedEvent>();
            var root = JObject.Parse(rawBody);
            var entries = root["entry"] as JArray;

            if (entries == null)
                return result;

            foreach (var entry in entries.OfType<JObject>())
            {
                var pageId = entry["id"]?.ToString();
                var changes = entry["changes"] as JArray;

                if (changes == null)
                    continue;

                foreach (var change in changes.OfType<JObject>())
                {
                    var field = change["field"]?.ToString();
                    var value = change["value"] as JObject;

                    if (value == null)
                        continue;

                    var item = value["item"]?.ToString();
                    var verb = value["verb"]?.ToString();
                    var message = value["message"]?.ToString()
                        ?? value["comment"]?["message"]?.ToString();
                    var commentId = value["comment_id"]?.ToString()
                        ?? value["comment"]?["id"]?.ToString();

                    if (!string.Equals(field, "feed", StringComparison.OrdinalIgnoreCase) ||
                        !string.Equals(item, "comment", StringComparison.OrdinalIgnoreCase) ||
                        string.IsNullOrWhiteSpace(message))
                    {
                        continue;
                    }

                    result.Add(new NormalizedEvent
                    {
                        Header = new EventHeader
                        {
                            EventId = value["comment_id"]?.ToString()
                                ?? value["id"]?.ToString()
                                ?? Guid.NewGuid().ToString("N"),
                            Source = "facebook-webhook",
                            StudentId = "6451071021",
                            StudentName = "Pham Cong Duc",
                            Timestamp = DateTime.UtcNow
                        },
                        Body = new EventBody
                        {
                            Type = "comment",
                            Action = string.IsNullOrWhiteSpace(verb) ? "created" : verb,
                            PageId = pageId,
                            PostId = value["post_id"]?.ToString(),
                            CommentId = commentId,
                            Message = message,
                            SenderName = value["from"]?["name"]?.ToString(),
                            SenderId = value["from"]?["id"]?.ToString()
                        }
                    });
                }
            }

            return result;
        }
    }
}
