using System.Globalization;
using System.Text;
using FacebookPageAPI.Models;

namespace FacebookPageAPI.Services
{
    public class AiAnalysisService
    {
        private readonly ILogger<AiAnalysisService> _logger;

        private static readonly string[] PositiveKeywords =
        {
            "tot", "hay", "tuyet", "xuat sac", "tuyet voi", "hai long", "hanh phuc",
            "thich", "yeu", "ung", "dinh", "xin", "chat", "ok", "duoc",
            "nhanh", "nhiet tinh", "chu dao", "tan tinh", "chuyen nghiep",
            "cam on", "ung ho", "recommend", "uy tin", "dang tin",
            "quay lai", "gioi thieu", "giao hang nhanh", "dung hen", "chinh hang",
            "chat luong", "ho tro rat nhanh"
        };

        private static readonly string[] NegativeKeywords =
        {
            "te", "that vong", "qua te", "chan", "khong hai long", "lua", "lua dao",
            "gia", "fake", "hang gia", "kem chat luong", "chua nhan", "khong nhan",
            "mat hang", "thieu hang", "cho mai", "cho lau", "lau qua", "minh cho",
            "khong lien he", "khong ho tro", "thai do", "bat lich su", "dat", "mac qua",
            "khong dang", "phi tien", "khong bao gio mua", "khong recommend",
            "canh bao", "trai nghiem te", "trai nghiem qua te"
        };

        private static readonly string[] PriceKeywords =
        {
            "gia", "bao nhieu", "gia ca", "chi phi", "bao tien", "may tien",
            "price", "gia ban", "gia si", "gia le", "mua o dau", "order"
        };

        private static readonly string[] ComplaintKeywords =
        {
            "khieu nai", "phan nan", "khong nhan", "chua nhan", "mat hang",
            "thieu hang", "san pham loi", "hong", "vo", "khong dung",
            "giao sai", "hoan tien", "doi tra", "tra hang", "cho lau", "lau qua"
        };

        private static readonly string[] InfoKeywords =
        {
            "?", "cho hoi", "dia chi", "o dau", "nhu the nao", "the nao",
            "huong dan", "cach dung", "size", "mau", "co san", "con hang",
            "ship", "giao hang", "lien he", "hotline", "zalo"
        };

        private static readonly string[] SpamKeywords =
        {
            "kiem tien", "lam giau", "dau tu", "loi nhuan", "click here",
            "free", "mien phi", "giveaway", "trung thuong", "lottery",
            "http://", "https://", "bit.ly", "tinyurl", "bit.do", "telegram"
        };

        private static readonly string[] ChatKeywords =
        {
            "chao", "hi", "hello", "hey", "xin chao", "shop oi",
            "ban oi", "alo", "iu shop", "fan cua shop"
        };

        public AiAnalysisService(ILogger<AiAnalysisService> logger)
        {
            _logger = logger;
        }

        public Task<AiAnalysisResult> AnalyzeAsync(string? message)
        {
            if (string.IsNullOrWhiteSpace(message))
            {
                return Task.FromResult(new AiAnalysisResult
                {
                    Intent = "empty",
                    Sentiment = "neutral",
                    Confidence = 1.0
                });
            }

            var result = AnalyzeByKeywords(message);

            _logger.LogInformation(
                "[AI-Sentiment] Message='{Message}' Sentiment={Sentiment} Intent={Intent} Confidence={Confidence:P0}",
                message.Length > 80 ? message[..80] + "..." : message,
                result.Sentiment,
                result.Intent,
                result.Confidence);

            return Task.FromResult(result);
        }

        private static AiAnalysisResult AnalyzeByKeywords(string message)
        {
            var text = NormalizeText(message);

            var positiveScore = CountMatches(text, PositiveKeywords);
            var negativeScore = CountMatches(text, NegativeKeywords);
            var priceScore = CountMatches(text, PriceKeywords);
            var complaintScore = CountMatches(text, ComplaintKeywords);
            var infoScore = CountMatches(text, InfoKeywords);
            var spamScore = CountMatches(text, SpamKeywords);
            var chatScore = CountMatches(text, ChatKeywords);

            var sentiment = "neutral";
            var confidence = 0.6;

            if (positiveScore > negativeScore && positiveScore > 0)
            {
                sentiment = "positive";
                confidence = Math.Min(0.95, 0.65 + positiveScore * 0.1);
            }
            else if (negativeScore > positiveScore && negativeScore > 0)
            {
                sentiment = "negative";
                confidence = Math.Min(0.95, 0.65 + negativeScore * 0.1);
            }
            else if (positiveScore == negativeScore && positiveScore > 0)
            {
                sentiment = "neutral";
                confidence = 0.55;
            }

            string intent;
            if (spamScore >= 1)
                intent = "spam";
            else if (complaintScore >= 1 || negativeScore >= 2)
                intent = "khieu_nai";
            else if (priceScore >= 1)
                intent = "hoi_gia";
            else if (positiveScore >= 2)
                intent = "khen";
            else if (chatScore >= 1 && text.Length < 30)
                intent = "chat_chat";
            else if (infoScore >= 1)
                intent = "hoi_thong_tin";
            else
                intent = "khac";

            return new AiAnalysisResult
            {
                Intent = intent,
                Sentiment = sentiment,
                Confidence = confidence,
                IsSpam = intent == "spam",
                SpamReason = intent == "spam" ? "Contains suspicious advertising keyword or link" : string.Empty,
                SpamLevel = intent == "spam" ? SpamLevel.Mild : SpamLevel.None
            };
        }

        private static int CountMatches(string text, string[] keywords)
        {
            return keywords.Count(keyword => text.Contains(keyword, StringComparison.OrdinalIgnoreCase));
        }

        private static string NormalizeText(string text)
        {
            var normalized = text.ToLowerInvariant().Normalize(NormalizationForm.FormD);
            var builder = new StringBuilder(capacity: normalized.Length);

            foreach (var ch in normalized)
            {
                var category = CharUnicodeInfo.GetUnicodeCategory(ch);
                if (category != UnicodeCategory.NonSpacingMark)
                    builder.Append(ch == 'đ' ? 'd' : ch);
            }

            return builder.ToString().Normalize(NormalizationForm.FormC).Trim();
        }
    }
}
