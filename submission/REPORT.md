# Báo cáo Day 25: SRE cho dịch vụ LLM

Họ tên: Khuất Duy Hiếu · MSSV: 2A202603383 · Máy đo: Intel Core Ultra 7 155H, 22 luồng logic, Fedora Linux 45 Workstation, Python 3.15.2 (x86_64)

Mọi số liệu dẫn kèm đường dẫn tệp trong `results/`.

## Phần A: SLI, SLO và baseline

**A1.** SLI đã chọn và lý do tách TTFT/TPOT:

- **Availability SLI** = số request gateway trả `200` / tổng request hợp lệ (đếm theo `status` trong log JSON). Mục tiêu 99% trong 30 ngày (`submission/slo.json`, giữ nguyên).
- **Latency SLI** = tỉ lệ request có `ttft_ms` ≤ 800 ms, đo tại gateway từ lúc nhận request đến token đầu tiên (gồm cả hàng đợi, retry, backoff). SLO: p95 TTFT ≤ 800 ms. Chỉ số gộp mà lab dùng là `good_rate` = thành công **và** TTFT ≤ 800 ms.
- **Không gộp TTFT và TPOT.** Với streaming, người dùng thấy câu trả lời "bắt đầu" ở token đầu; TTFT bị chi phối bởi hàng đợi decode slot, retry/backoff và prefill, còn TPOT là tốc độ decode của model, gần như hằng (baseline: `tpot_ms` p50 8,16 / p95 8,23 ms trong khi TTFT p50 124,9 → p99 214,9 ms, `results/baseline.json`). Tổng latency = TTFT + (n_out−1)·TPOT phụ thuộc `max_tokens`, nên một câu trả lời dài sẽ "vi phạm" dù hệ thống khoẻ. Hai số có cách sửa khác nhau (TTFT: admission control, thêm slot, bớt retry; TPOT: model nhỏ hơn, batching), nên tách SLI để cảnh báo trỏ đúng nguyên nhân. TPOT theo dõi như chỉ số phụ, không đưa vào SLO.

**A2.** p95 TTFT tự tính và so với `results/baseline.json`:

Đọc `results/baseline.requests.jsonl` (137 dòng, đều `status` 200), sắp `ttft_ms` tăng dần, lấy phần tử thứ `int(0.95·137)` = 130 (nearest-rank, cùng cách với `gwmod.pct`): **168,3 ms**, khớp đúng `ttft_ms.p95` = 168,3 trong `results/baseline.json`. p50 = 124,9 và p99 = 214,9 cũng khớp. Nếu dùng nội suy tuyến tính (`statistics.quantiles(..., method="inclusive")`) thì ra 166,46 ms: lệch ~2 ms chỉ do định nghĩa percentile; với mẫu nhỏ (137 request) mỗi định nghĩa rơi vào điểm khác nhau ở đuôi, nên cần ghi rõ phương pháp và cỡ mẫu. `meets_slo` = true, `success_rate` = 1,0.

```python
import json
t = sorted(r["ttft_ms"] for r in map(json.loads, open("results/baseline.requests.jsonl")) if r["status"] == 200)
print(t[int(0.95 * len(t))])  # 168.3
```

**A3.** Error budget 30 ngày: 30 × 1440 = 43 200 phút; budget = 1% → **432 phút** "hỏng hoàn toàn". Ở 300 req/phút: 300 × 43 200 = 12 960 000 request/30 ngày, budget = 1% = **129 600 request lỗi**. Tương đương 4 320 request lỗi/ngày nếu tiêu đều (burn rate 1).

## Phần B: Resilience dưới chaos

**B1.** Bảng trước/sau theo từng hook. Mỗi dòng là một lần `python3 lab.py chaos --out <thư mục>` sau đúng một thay đổi, tính dồn từ trên xuống. Ô = `success_rate` / p95 TTFT (ms) / `amplification`.

| Thay đổi (thư mục kết quả) | errors: success / p95 / amp | outage: success / p95 / amp | ratelimit: success / p95 / amp |
|---|---|---|---|
| starter (`results/before/chaos.json`) | 0,7681 / 153,2 / 1,0 | 0,0 / – / 1,0 | 0,8519 / 172,3 / 1,0 |
| `is_retryable` = {429,5xx}, `max_attempts` 3, backoff 0 (`results/steps/b1-retry-no-backoff/`) | 0,9855 / 153,2 / 1,275 | 0,0 / – / **3,0** | 0,8519 / 171,1 / 1,321 |
| + `backoff_delay` full jitter (base 50 ms, cap 300 ms), chờ đúng `retry-after` (`results/steps/b2-backoff-jitter/`) | 1,0 / 207,4 / 1,29 | 0,0 / – / 3,0 | 0,9259 / **2119,6** / 1,321 |
| + `CircuitBreaker` 3 trạng thái, ngưỡng 5, reset 2 s (`results/steps/b3-breaker/`) | 1,0 / 208,0 / 1,29 | 0,0 / – / **0,261** | 0,9259 / 2092,8 / 1,284 |
| + `fallback_model` = `fallback-small` (`results/steps/b4-fallback/`) | 1,0 / 207,5 / 1,29 | **1,0** / 164,1 / 1,261 | 0,963 / 3054,5 / 1,593 |
| + bỏ 429 khỏi danh sách retry (`results/steps/b5-no-retry-429/`) | 1,0 / 206,7 / 1,29 | 1,0 / 165,1 / 1,261 | 0,8519 / 156,4 / 1,111 |
| **bản nộp** (`results/chaos.json`) | **1,0 / 206,7 / 1,29** | **1,0 / 164,5 / 1,261** | **0,8519 / 170,7 / 1,074** |

Đọc theo cơ chế:

- **Retry** cứu `errors` (20% lỗi 503 độc lập: 3 lần thử thì xác suất hỏng cả ba ≈ 0,2³ = 0,8%), nhưng ở `outage` retry tức thời nhân tải lên model đã chết: 207 provider call cho 69 request (×3,0), đúng lúc provider yếu nhất. Đây là retry storm thu nhỏ.
- **Full jitter** đẩy p95 `errors` từ 153 lên 207 ms (thêm tối đa 50 + 100 ms chờ) nhưng vẫn xa ngưỡng 800 ms và đưa success lên 1,0; nó trải các retry ra thay vì dồn cùng lúc.
- **Breaker** là thứ chặn khuếch đại: sau 5 lỗi liên tiếp, `main-large` bị ngắt, `outage` chỉ còn 18 call tới model chết (×0,261), gồm các lỗi mở breaker và probe half-open mỗi 2 s.
- **Fallback** biến những request bị ngắt thành thành công: `outage` `fallback_share` = 1,0; trong `results/chaos-outage.requests.jsonl` có 63 request đi thẳng `fallback-small` với `attempts` = 1 (breaker đang mở) và 6 request `attempts` = 4 (3 lần `main-large` + 1 fallback) lúc breaker chưa mở. Amplification 1,261 ≤ 1,6 nhờ breaker; thiếu breaker thì mỗi request tốn 3 + 1 = 4 call.
- Ở `errors` breaker gần như không mở (cần 5 lỗi liên tiếp, xác suất 0,2⁵ ≈ 0,03%), nên `fallback_share` = 0: không degrade chất lượng khi không cần.

**B2.** Status được retry: **500, 502, 503, 504**, tức lỗi tạm thời phía server (quá tải, bad gateway, timeout); gửi lại đúng request đó có xác suất thành công độc lập. **Không retry 4xx**: 400 (body sai), 401/403 (key sai hoặc thiếu quyền), 404 (model không tồn tại), 413 (prompt quá dài) là lỗi tất định; gửi lại y hệt sẽ hỏng y hệt. Retry chúng chỉ (1) nhân tải lên provider, tăng amplification mà success không đổi; (2) cộng thêm backoff vào TTFT trước khi trả lỗi; (3) với 401 còn có thể làm khoá key do quá nhiều lần auth thất bại, và che mất lỗi cấu hình mà lẽ ra phải báo ngay. Mọi request ở đây là chat completion không có side effect (idempotent), nên retry 5xx an toàn; nếu có tool call ghi dữ liệu thì cần idempotency key trước khi retry. **429** là trường hợp riêng, xem B3.

**B3.** Đánh đổi `retry-after` với TTFT ở `ratelimit`. Provider trả `retry-after` ≥ 1 s (`max(1, round(wait))` trong provider), nên một request phải chờ `retry-after` thì TTFT chắc chắn > 1 000 ms, vượt SLO 800 ms. Hai lựa chọn đã đo:

| Kịch bản `ratelimit` | success | good_rate | p95 TTFT | p99 TTFT | amp |
|---|---|---|---|---|---|
| Chờ đúng `retry-after` rồi retry 429, có fallback (`results/steps/b4-fallback/chaos.json`) | 0,963 | 0,8148 | 3 054,5 | 4 047,2 | 1,593 |
| Không retry 429, trả lỗi ngay (`results/steps/b5-no-retry-429/chaos.json`) | 0,8519 | 0,8519 | 156,4 | 278,1 | 1,111 |

Chờ `retry-after` cứu `success_rate` (0,852 → 0,963: 9 request đổi từ 429 thành 200), nhưng các request đó đều đến trễ 1–4 s, và chúng giữ chỗ trong bucket ITPM nên 3 request vốn đạt bị đẩy ra ngoài 800 ms: `good_rate` **giảm** 0,852 → 0,815, p95 TTFT nhảy từ 156 lên 3 054 ms, và tải tăng ×1,59 (fallback dùng chung key nên cũng nhận 429). **Tôi chọn fail fast cho 429** (bản nộp: success 0,8519, p95 170,7 ms, amp 1,074, `results/chaos.json`). Với agent CSKH tương tác, câu trả lời sau 3 s gần như vô dụng, mà gửi lại sớm hơn `retry-after` thì chắc chắn bị 429 lần nữa. Gateway trả 429 về client để client (hoặc tenant `batch`, nơi latency không quan trọng) tự chờ `retry-after`. Cách sửa gốc là capacity: xin tăng ITPM, chia key theo tenant, giới hạn tenant ở gateway (Phần C) để không chạm trần provider. `backoff_delay` vẫn tôn trọng `retry-after` nếu status retry được có kèm header này.

## Phần C: Công bằng giữa tenant và load shedding

**C1.** Cách chọn `tenant_rate_per_s`, `tenant_burst`: _(điền)_

**C2.** 503 sớm so với xếp hàng, số `shop`/`noisy` trước và sau: _(điền)_

**C3.** Token bucket khi có nhiều replica và bản production: _(điền)_

## Phần D: Capacity, đầu gối, Little's law

**D1.** Đầu gối trước và sau, goodput theo offered: _(điền)_

**D2.** Kiểm Little's law: _(điền)_

**D3.** Số replica cho 60 req/s và giả định: _(điền)_

## Phần E: Cảnh báo, runbook, postmortem

**E1.** Ngưỡng và % budget mỗi rule: _(điền)_

**E2.** Runbook cảnh báo page nhanh: _(điền)_

**E3.** Postmortem sự cố `fast_burn` (≤ 1 trang): _(điền)_

## Ghi chú dùng AI

_(điền)_
