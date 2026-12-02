# kafka-redis-lab

Phòng thí nghiệm Spring Boot 4.1 (Java 21+) gom các tình huống thường gặp của **Kafka** và **Redis** vào một ứng dụng. Mỗi tình huống là một class riêng (`K01…`, `R01…`, `C01…`), kích hoạt qua REST. Kết quả phía consumer được ghi vào nhật ký trong bộ nhớ, xem tại `GET /api/logs`.

## Chạy

```bash
docker compose up -d                  # Kafka 4.1 (KRaft) :9092 + Redis 7.4 :6380
docker compose --profile ui up -d     # thêm Kafka UI http://localhost:8081, RedisInsight http://localhost:5540
mvn spring-boot:run                   # app: http://localhost:8080
mvn test                              # integration test bằng Testcontainers (cần Docker)
```

- Redis trong compose được map ra cổng **6380**, để không đụng Redis cài sẵn trên máy ở 6379. Có thể đổi bằng biến `REDIS_HOST`, `REDIS_PORT`, `KAFKA_BOOTSTRAP`.
- Xem kết quả: `GET /api/logs?channel=kafka.k08`. Kênh là tiền tố, ví dụ `kafka`, `redis.r14`, `combo`. Xoá log: `DELETE /api/logs`.
- Dọn toàn bộ key của lab: `DELETE /api/redis/r20/keys?pattern=lab:*`.
- Mọi request mẫu nằm trong [`requests.http`](requests.http), mở được bằng IntelliJ hoặc VS Code REST Client.
- **Swagger UI**: `http://localhost:8080/swagger-ui.html` (spec thô ở `/v3/api-docs`) — gọi thử từng case Kafka/Redis/Combo ngay trên trình duyệt, không cần `requests.http`.

## Kafka

| # | Tình huống | Gọi | Quan sát |
|---|---|---|---|
| K01 | Gửi/nhận cơ bản | `POST /api/kafka/k01/basic?message=hi` | `kafka.k01` |
| K02 | Key → partition, thứ tự theo key, `concurrency=3` | `POST /api/kafka/k02/orders?customers=4&perCustomer=5`, `GET /api/kafka/k02/stats` | `kafka.k02` |
| K03 | Gửi sync / async callback / fire-and-forget / chỉ định partition + timestamp | `POST /api/kafka/k03/send?mode=sync\|async\|fire-and-forget\|partition` | `kafka.k03`, `kafka.k01` |
| K04 | Header (ProducerRecord và MessageBuilder) | `POST /api/kafka/k04/headers` | `kafka.k04` |
| K05 | Consumer group: chia tải trong group, broadcast giữa các group | `POST /api/kafka/k05/broadcast?count=9` | `kafka.k05.a`, `kafka.k05.b` |
| K06 | Batch listener (`max.poll.records`) | `POST /api/kafka/k06/batch?count=300` | `kafka.k06` |
| K07 | Commit offset thủ công, `ack.nack()` để giao lại | `POST /api/kafka/k07/manual-ack?message=nack-me` | `kafka.k07` |
| K08 | Retry chặn + Dead Letter Topic, lỗi không retry, poison pill | `POST /api/kafka/k08/retry?message=ok\|flaky\|fail\|invalid…`, `POST /api/kafka/k08/poison-pill` | `kafka.k08` |
| K09 | Retry không chặn bằng retry topic (`@RetryableTopic`, backoff 1s→2s→4s) + `@DltHandler` | `POST /api/kafka/k09/payments?failTimes=2` (9 = vào DLT, -1 = DLT ngay) | `kafka.k09` |
| K10 | Transaction của producer (`read_committed` và `read_uncommitted`); exactly-once consume→process→produce | `POST /api/kafka/k10/tx?fail=true`, `POST /api/kafka/k10/eos?text=boom` | `kafka.k10` |
| K11 | Request/Reply (`ReplyingKafkaTemplate` + `@SendTo`) | `GET /api/kafka/k11/quote?symbol=FPT&quantity=10` | response |
| K12 | Lọc bản ghi (`RecordFilterStrategy`) | `POST /api/kafka/k12/filter` | `kafka.k12` |
| K13 | Nhiều kiểu message trên một topic (`@KafkaHandler`) | `POST /api/kafka/k13/notifications` | `kafka.k13` |
| K14 | Replay: seek về đầu, cuối, timestamp hoặc offset | `POST /api/kafka/k14/send`, `POST /api/kafka/k14/replay?from=beginning\|end\|timestamp\|offset&value=` | `kafka.k14` |
| K15 | Kafka Streams word count + Interactive Query | `POST /api/kafka/k15/text?text=...`, `GET /api/kafka/k15/counts` | `kafka.k15` |
| K16 | Admin: topic, consumer group, lag | `GET /api/kafka/k16/topics`, `POST /api/kafka/k16/topics?name=x&partitions=6`, `GET /api/kafka/k16/groups`, `GET /api/kafka/k16/groups/lab-orders/lag` | response |
| K17 | Topic nén log (compaction) + tombstone | `PUT/DELETE /api/kafka/k17/compacted/{key}`, `GET /api/kafka/k17/compacted`, `GET …/compacted/raw` | `kafka.k17` |
| K18 | Gán partition thủ công (không qua group); vòng đời container | `POST /api/kafka/containers/k18-partition0/start`, `GET /api/kafka/containers`, `POST /api/kafka/containers/{id}/pause\|resume\|stop\|start` | `kafka.k18` |

Cấu hình chung nằm trong `KafkaConfig` và `application.yml`:
- Producer idempotent, `acks=all`, giá trị dạng JSON (Jackson 3) có header kiểu.
- `ErrorHandlingDeserializer` để message hỏng không làm kẹt consumer.
- `DefaultErrorHandler` retry 2 lần rồi chuyển sang `<topic>.DLT`.

## Redis

| # | Tình huống | Gọi |
|---|---|---|
| R01 | String: TTL, NX/XX, INCR, MSET/MGET, GETEX/GETDEL, lưu object JSON | `POST /api/redis/r01/strings` |
| R02 | Hash: HINCRBY, HSETNX, TTL theo từng field (HEXPIRE, Redis 7.4+) | `POST /api/redis/r02/hash` |
| R03 | List: queue, stack, list mới nhất (LTRIM), hàng đợi tin cậy (LMOVE), BLPOP | `POST /api/redis/r03/list` |
| R04 | Set: giao, hợp, hiệu, SRANDMEMBER, SPOP | `POST /api/redis/r04/set` |
| R05 | Sorted Set: bảng xếp hạng | `POST /api/redis/r05/leaderboard/{player}?points=10`, `GET /api/redis/r05/leaderboard`, `POST /api/redis/r05/demo` |
| R06 | HyperLogLog: đếm unique, so sánh sai số và bộ nhớ với Set | `POST /api/redis/r06/hyperloglog?unique=20000` |
| R07 | Bitmap: điểm danh, BITCOUNT, BITOP AND/OR | `POST /api/redis/r07/bitmap` |
| R08 | Geo: khoảng cách, tìm quanh một điểm | `POST /api/redis/r08/geo`, `GET /api/redis/r08/geo/nearby?lon=105.85&lat=21.03&km=2` |
| R09 | Spring Cache: `@Cacheable` / `@CachePut` / `@CacheEvict`, `sync=true`, TTL riêng từng cache | `GET /api/redis/r09/products/1` (gọi 2 lần), `PUT …/products/1/price?price=99000`, `DELETE …/products/cache` |
| R10 | Cache-aside viết tay: negative cache, TTL jitter, mutex chống stampede | `GET /api/redis/r10/cache-aside/2`, `…/404` |
| R11 | Khoá phân tán (SET NX PX + Lua unlock): so sánh có và không có khoá, an toàn của token và TTL | `POST /api/redis/r11/lock/counter?workers=50&useLock=false\|true`, `POST /api/redis/r11/lock/safety` |
| R12 | Rate limit: fixed window, sliding window (Lua), token bucket (Lua); trả 429 khi vượt | `GET /api/redis/r12/rate-limit/{fixed\|sliding\|bucket}/{user}`, `POST …/{algo}/burst` |
| R13 | Pub/Sub: kênh và pattern | `POST /api/redis/r13/publish?channel=lab:news:sport&message=goal` |
| R14 | Streams + consumer group: XACK, PEL, XPENDING, XCLAIM | `POST /api/redis/r14/stream?note=ok\|fail`, `GET /api/redis/r14/stream`, `POST /api/redis/r14/stream/claim` |
| R15 | MULTI/EXEC + WATCH (optimistic lock); Redis không rollback | `POST /api/redis/r15/transaction?conflict=true` |
| R16 | Pipelining (so sánh thời gian) | `POST /api/redis/r16/pipeline?ops=5000` |
| R17 | Lua script nguyên tử: flash sale không bán vượt | `POST /api/redis/r17/flash-sale?stock=10&requests=100&atomic=false\|true` |
| R18 | Keyspace notification: sự kiện key hết hạn | `POST /api/redis/r18/expire?seconds=3` → log `redis.r18` |
| R19 | Spring Data Redis Repository (`@RedisHash`, `@Indexed`, `@TimeToLive`) | `POST /api/redis/r19/sessions?userId=u1`, `GET /api/redis/r19/sessions?userId=u1`, `GET …/{id}/raw` |
| R20 | SCAN thay vì KEYS, UNLINK | `GET /api/redis/r20/keys?pattern=lab:*`, `DELETE /api/redis/r20/keys?pattern=lab:*` |

## Kafka + Redis

| # | Tình huống | Gọi |
|---|---|---|
| C01 | Consumer idempotent: dedup theo `eventId` bằng `SET NX` | `POST /api/combo/c01/events?times=3`, `GET /api/combo/c01/balances` |
| C02 | Huỷ cache theo sự kiện Kafka, áp dụng cho mọi instance | `PUT /api/combo/c02/products/3/price?price=12345` rồi `GET /api/redis/r09/products/3` |
| C03 | Phân tích thời gian thực: batch listener → pipeline ZINCRBY + PFADD | `POST /api/combo/c03/pageviews?count=1000`, `GET /api/combo/c03/trending` |

## Lưu ý

- **K10:** container có transaction không gắn `CommonErrorHandler`. Nếu error handler "phục hồi" bản ghi (đẩy sang DLT), transaction sẽ được **commit**, kéo theo cả message đã gửi ở lần thử lỗi. Ở đây dùng `AfterRollbackProcessor`.
- **K17:** compaction chỉ chạy trên segment đã đóng. Segment được cấu hình đóng sau 10 giây, nên phải gửi thêm bản ghi sau khoảng đó, rồi xem lại `/compacted/raw`.
- **K18:** listener đọc lại partition 0 từ offset 0 mỗi lần start, vì `initialOffset = "0"`.
- **R11:** khi chạy thật nên dùng Redisson (có watchdog gia hạn khoá, RedLock…).
- **R18:** app tự bật `notify-keyspace-events` nếu Redis chưa bật. Với Redis managed không cho chạy `CONFIG`, hãy bật trong cấu hình của dịch vụ.
- **Chưa có:** Kafka nhiều broker (replication/ISR, failover), Redis Cluster/Sentinel, SSL/SASL. Muốn thử thì cần thêm file compose riêng.
