# FacebookPageAPI - Bai 3 Sentiment AI va tu dong hoa

Project hien thuc yeu cau Bai 3:

- Phan tich cam xuc binh luan: `positive`, `neutral`, `negative`.
- Nhan dien intent/spam bang tap tu khoa tieng Viet.
- Tu dong quyet dinh hanh dong:
  - Tich cuc -> gui loi cam on.
  - Tieu cuc -> gui loi xin loi.
  - Spam/link la -> an binh luan.
- Retry voi exponential backoff.
- Circuit breaker cho Facebook API.
- Kafka consumer idempotent voi `EventId`/`command_id`.
- Dead Letter Queue va canh bao van hanh.

## Chay project

```powershell
dotnet restore
dotnet run
```

Swagger:

```text
https://localhost:63685/swagger
http://localhost:63686/swagger
```

Kafka dang duoc cau hinh tai `KafkaConfig:BootstrapServers = localhost:9092`.
Consumer lang nghe topic `raw_events`, DLQ publish vao topic `dead_letter`.

## Endpoint demo nhanh

### 1. Phan tich cam xuc

`POST /api/analyze`

```json
{
  "message": "Dich vu rat tot, minh se quay lai",
  "senderName": "Duc"
}
```

Ket qua mong doi: `Sentiment = positive`.

Thu them:

```json
{ "message": "San pham tam on" }
```

```json
{ "message": "Trai nghiem qua te" }
```

```json
{ "message": "Nhan qua mien phi tai https://bit.ly/demo" }
```

### 2. Chay tron pipeline AI -> decision

`POST /api/test/sample`

```json
{
  "message": "Shop ho tro rat nhanh",
  "senderName": "Duc"
}
```

API tra ve sentiment, intent, action, auto-reply preview va ly do vi sao he thong chon hanh dong do.

### 3. Idempotent consumer

`POST /api/test/duplicate-event`

Lan 1 xu ly binh thuong. Lan 2 dung cung `EventId`, he thong tra ve `SKIPPED_DUPLICATE`, chung minh khong reply lan 2.

### 4. Retry -> Dead Letter Queue -> Alert

`POST /api/test/retry-dlq`

Endpoint mo phong Facebook API timeout. `RetryService` thu lai theo backoff 1s, 2s, 4s. Sau khi het so lan retry, message duoc dua vao DLQ va tao alert.

Kiem tra:

- `GET /api/dlq`
- `GET /api/alerts`

### 5. Circuit breaker

`POST /api/test/circuit-breaker`

Endpoint mo phong Facebook API loi lien tiep. Sau 5 loi, breaker `facebook-api-demo` chuyen sang `Open`.

Kiem tra:

- `GET /api/circuit-breakers`

### 6. Trang thai xu ly event

`GET /api/states`

Dung de xem event da qua cac trang thai `Received`, `Processing`, `Processed`, `Replied`, `Hidden`, `Failed`, `Skipped`.

## Vi tri hien thuc 4 co che bat buoc

- Retry: `Services/RetryService.cs`
  - Gioi han so lan retry bang `RetryConfig:MaxRetries`.
  - Exponential backoff theo `BaseDelayMs * ExponentialBase^(attempt - 1)`.
  - Retry timeout, network, 5xx; khong retry loi invalid token/400/401.

- Circuit breaker: `Services/CircuitBreakerService.cs`
  - Sau `CircuitBreakerConfig:FailureThreshold` loi lien tiep thi Open.
  - Cho `OpenDurationSeconds`, sau do HalfOpen de thu lai.
  - Neu HalfOpen thanh cong thi Closed, neu loi thi Open lai.

- Idempotent Kafka consumer: `Services\IdempotencyService.cs` va `Services\KafkaConsumerService.cs`
  - Moi event dung `Header.EventId` nhu `command_id`.
  - Neu `EventId` da ton tai thi skip, khong gui reply/hidden lan 2.

- Dead Letter Queue va alert: `Services\DeadLetterQueueService.cs` va `Services\OperationalAlertService.cs`
  - Khi retry het lan hoac circuit breaker open, message duoc publish vao Kafka topic `dead_letter`.
  - Neu publish Kafka loi, van luu ban sao in-memory de khong mat message khi demo.
  - Moi DLQ message tao alert operational va xem duoc qua `/api/alerts`.
