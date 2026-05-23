using FacebookPageAPI.Models;
using FacebookPageAPI.Services;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

builder.Services.AddHttpClient("facebook", client =>
{
    client.Timeout = TimeSpan.FromSeconds(10);
});

builder.Services.AddSingleton<AiAnalysisService>();
builder.Services.AddSingleton<RetryService>();
builder.Services.AddSingleton<CircuitBreakerService>();
builder.Services.AddSingleton<DeadLetterQueueService>();
builder.Services.AddSingleton<IdempotencyService>();
builder.Services.AddSingleton<DecisionService>();
builder.Services.AddSingleton<OperationalAlertService>();
builder.Services.AddSingleton<EventProcessingService>();
builder.Services.AddSingleton<KafkaProducerService>();
builder.Services.AddSingleton<FacebookWebhookService>();
builder.Services.AddHostedService<KafkaConsumerService>();

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.MapGet("/", () => Results.Ok(new
{
    service = "FacebookPageAPI",
    assignment = "Bai 3 - Sentiment AI and automation",
    swagger = "/swagger",
    health = "/health"
}));

app.MapGet("/health", () => Results.Ok(new
{
    status = "ok",
    time = DateTime.UtcNow
}));

app.MapGet("/api/facebook/webhook", (HttpRequest request, IConfiguration config) =>
{
    var mode = request.Query["hub.mode"].ToString();
    var token = request.Query["hub.verify_token"].ToString();
    var challenge = request.Query["hub.challenge"].ToString();
    var expectedToken = config["FacebookConfig:VerifyToken"] ?? "facebook_page_api_verify";

    if (mode == "subscribe" && token == expectedToken)
        return Results.Text(challenge);

    return Results.Unauthorized();
});

app.MapPost("/api/facebook/webhook", async (HttpRequest request, FacebookWebhookService webhook) =>
{
    using var reader = new StreamReader(request.Body);
    var rawBody = await reader.ReadToEndAsync();
    var events = await webhook.HandleWebhookAsync(rawBody);

    return Results.Ok(new
    {
        received = events.Count,
        eventIds = events.Select(e => e.Header.EventId)
    });
});

app.MapPost("/api/analyze", async (AnalyzeRequest request, AiAnalysisService ai) =>
{
    var result = await ai.AnalyzeAsync(request.Message);
    return Results.Ok(new
    {
        request.Message,
        result.Sentiment,
        result.Intent,
        result.Confidence,
        result.IsSpam,
        SpamLevel = result.SpamLevel.ToString()
    });
});

app.MapPost("/api/events/process", async (NormalizedEvent ev, EventProcessingService processor) =>
{
    var result = await processor.ProcessAsync(ev);
    return Results.Ok(result);
});

app.MapPost("/api/kafka/publish-test", async (AnalyzeRequest request, KafkaProducerService producer) =>
{
    var ev = CreateEvent(request.Message ?? "Shop ho tro rat nhanh, minh se quay lai", request.SenderName);
    var result = await producer.PublishRawEventAsync(ev);

    return Results.Ok(new
    {
        ev.Header.EventId,
        topic = result.Topic,
        partition = result.Partition.Value,
        offset = result.Offset.Value,
        note = "Da publish vao topic raw_events. Mo Kafka UI de xem message."
    });
});

app.MapPost("/api/test/sample", async (AnalyzeRequest request, EventProcessingService processor) =>
{
    var ev = CreateEvent(request.Message, request.SenderName);
    var result = await processor.ProcessAsync(ev);
    return Results.Ok(result);
});

app.MapPost("/api/test/duplicate-event", async (EventProcessingService processor) =>
{
    var ev = CreateEvent("Shop ho tro rat nhanh, minh se quay lai", "Demo User");
    ev.Header.EventId = "demo-duplicate-command-id";

    var first = await processor.ProcessAsync(ev);
    var second = await processor.ProcessAsync(ev);

    return Results.Ok(new
    {
        note = "Lan 2 bi skip de chung minh idempotent consumer khong reply trung.",
        first,
        second
    });
});

app.MapPost("/api/test/retry-dlq", async (RetryService retry, DeadLetterQueueService dlq) =>
{
    var ev = CreateEvent("Mo phong Facebook API timeout de test retry va DLQ", "Demo User");
    var attempts = 0;

    try
    {
        await retry.ExecuteAsync("SimulatedFacebookTimeout", () =>
        {
            attempts++;
            throw new TaskCanceledException("Simulated timeout");
        });
    }
    catch (RetryExhaustedException ex)
    {
        await dlq.PublishAsync(ev, "SIMULATED_FACEBOOK_TIMEOUT", ex.Message, ex.AttemptCount);
    }

    return Results.Ok(new
    {
        attempts,
        retryPolicy = "1s -> 2s -> 4s, then dead_letter",
        dlq = dlq.GetStats()
    });
});

app.MapPost("/api/test/circuit-breaker", async (CircuitBreakerService breaker) =>
{
    var failures = 0;

    for (var i = 0; i < 6; i++)
    {
        try
        {
            await breaker.ExecuteAsync("facebook-api-demo", () =>
            {
                failures++;
                throw new HttpRequestException("Simulated Facebook API 500");
            });
        }
        catch
        {
        }
    }

    return Results.Ok(new
    {
        failures,
        circuit = breaker.GetInfo("facebook-api-demo"),
        note = "Sau 5 loi lien tiep, circuit breaker chuyen sang Open."
    });
});

app.MapGet("/api/states", (EventProcessingService processor) =>
    Results.Ok(processor.GetStateRecords()));

app.MapGet("/api/idempotency", (IdempotencyService idempotency) =>
    Results.Ok(idempotency.GetStats()));

app.MapGet("/api/dlq", (DeadLetterQueueService dlq) =>
    Results.Ok(new { stats = dlq.GetStats(), messages = dlq.GetAll() }));

app.MapGet("/api/alerts", (OperationalAlertService alerts) =>
    Results.Ok(alerts.GetAll()));

app.MapGet("/api/circuit-breakers", (CircuitBreakerService breaker) =>
    Results.Ok(breaker.GetAllInfo()));

app.MapGet("/api/manual-review", (DecisionService decision) =>
    Results.Ok(decision.GetManualReviewQueue()));

app.Run();

static NormalizedEvent CreateEvent(string? message, string? senderName)
{
    return new NormalizedEvent
    {
        Header = new EventHeader
        {
            EventId = Guid.NewGuid().ToString("N"),
            Source = "facebook-page",
            StudentId = "6451071021",
            StudentName = "Pham Cong Duc",
            Timestamp = DateTime.UtcNow
        },
        Body = new EventBody
        {
            Type = "comment",
            Action = "created",
            PageId = "1056183227582621",
            CommentId = null,
            Message = message,
            SenderName = senderName,
            SenderId = "demo-user"
        }
    };
}

public record AnalyzeRequest(string? Message, string? SenderName = null);
