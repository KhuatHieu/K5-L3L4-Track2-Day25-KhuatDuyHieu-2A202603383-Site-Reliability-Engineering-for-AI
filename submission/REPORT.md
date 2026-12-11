# Báo cáo Day 25: SRE cho dịch vụ LLM

Họ tên: Khuất Duy Hiếu · MSSV: 2A202603383 · Máy đo: Intel Core Ultra 7 155H, 22 luồng logic, Fedora Linux 45 Workstation, Python 3.15.2 (x86_64)

Mọi số liệu dẫn kèm đường dẫn tệp trong `results/`.

## Phần A: SLI, SLO và baseline

**A1.** SLI đã chọn và lý do tách TTFT/TPOT:

- **Availability SLI** = số request gateway trả `200` / tổng request hợp lệ (đếm theo `status` trong log JSON). Mục tiêu 99% trong 30 ngày (`submission/slo.json`, giữ nguyên).
- **Latency SLI** = tỉ lệ request có `ttft_ms` ≤ 800 ms, đo tại gateway từ lúc nhận request đến token đầu tiên (gồm cả hàng đợi, retry, backoff). SLO: p95 TTFT ≤ 800 ms. Chỉ số gộp mà lab dùng là `good_rate` = thành công **và** TTFT ≤ 800 ms.
- **Không gộp TTFT và TPOT.** Với streaming, người dùng thấy câu trả lời "bắt đầu" ở token đầu; TTFT bị chi phối bởi hàng đợi decode slot, retry/backoff và prefill, còn TPOT là tốc độ decode của model, gần như hằng (baseline: `tpot_ms` p50 8,14 / p95 8,19 ms trong khi TTFT p50 124,5 → p99 213,9 ms, `results/baseline.json`). Tổng latency = TTFT + (n_out−1)·TPOT phụ thuộc `max_tokens`, nên một câu trả lời dài sẽ "vi phạm" dù hệ thống khoẻ. Hai số có cách sửa khác nhau (TTFT: admission control, thêm slot, bớt retry; TPOT: model nhỏ hơn, batching), nên tách SLI để cảnh báo trỏ đúng nguyên nhân. TPOT theo dõi như chỉ số phụ, không đưa vào SLO.

**A2.** p95 TTFT tự tính và so với `results/baseline.json`:

Đọc `results/baseline.requests.jsonl` (137 dòng, đều `status` 200), sắp `ttft_ms` tăng dần, lấy phần tử thứ `int(0.95·137)` = 130 (nearest-rank, cùng cách với `gwmod.pct`): **166,5 ms**, khớp đúng `ttft_ms.p95` = 166,5 trong `results/baseline.json`. p50 = 124,5 và p99 = 213,9 cũng khớp. Nếu dùng nội suy tuyến tính (`statistics.quantiles(..., method="inclusive")`) thì ra 164,58 ms: lệch ~2 ms chỉ do định nghĩa percentile; với mẫu nhỏ (137 request) mỗi định nghĩa rơi vào điểm khác nhau ở đuôi, nên cần ghi rõ phương pháp và cỡ mẫu. `meets_slo` = true, `success_rate` = 1,0.

```python
import json
t = sorted(r["ttft_ms"] for r in map(json.loads, open("results/baseline.requests.jsonl")) if r["status"] == 200)
print(t[int(0.95 * len(t))])  # 166.5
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
| + `TokenBucket`/`should_shed` của Phần C, **bản nộp** (`results/chaos.json`) | **1,0 / 206,4 / 1,29** | **1,0 / 165,4 / 1,261** | **0,8519 / 170,2 / 1,074** |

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

Chờ `retry-after` cứu `success_rate` (0,852 → 0,963: 9 request đổi từ 429 thành 200), nhưng các request đó đều đến trễ 1–4 s, và chúng giữ chỗ trong bucket ITPM nên 3 request vốn đạt bị đẩy ra ngoài 800 ms: `good_rate` **giảm** 0,852 → 0,815, p95 TTFT nhảy từ 156 lên 3 054 ms, và tải tăng ×1,59 (fallback dùng chung key nên cũng nhận 429). **Tôi chọn fail fast cho 429** (bản nộp: success 0,8519, p95 170,2 ms, amp 1,074, `results/chaos.json`). Với agent CSKH tương tác, câu trả lời sau 3 s gần như vô dụng, mà gửi lại sớm hơn `retry-after` thì chắc chắn bị 429 lần nữa. Gateway trả 429 về client để client (hoặc tenant `batch`, nơi latency không quan trọng) tự chờ `retry-after`. Cách sửa gốc là capacity: xin tăng ITPM, chia key theo tenant, giới hạn tenant ở gateway (Phần C) để không chạm trần provider. `backoff_delay` vẫn tôn trọng `retry-after` nếu status retry được có kèm header này.

## Phần C: Công bằng giữa tenant và load shedding

**C1.** Cách chọn `tenant_rate_per_s` = 10, `tenant_burst` = 20, `max_inflight` = 16:

- **Capacity.** `main-large` có 6 decode slot. Thời gian một request giữ slot W = trung bình `total_ms` trong `results/baseline.requests.jsonl` = 379,6 ms (TTFT ~127 ms + 31 token × 8,14 ms). Thông lượng tối đa ≈ 6 / 0,380 ≈ **15,8 req/s** (đo được `max_goodput_rps` 17,5, `results/ramp_meta.json`; cao hơn một chút vì cách tính goodput, xem D2).
- **Rate theo tải bình thường của tenant, không chia đều capacity.** Lần đầu tôi đặt 6 req/s (≈ 16 req/s chia 3 tenant) và nó làm hỏng chính tenant hợp lệ: `shop` bình thường gửi 8 req/s (baseline, chaos), nên bucket 6/s chặn ~30% request của shop. Kết quả lưu ở `results/steps/c0-tenant-rate-6/`: `baseline.json` `success_rate` 0,7007 (`meets_slo` false), `chaos.json` `errors` 0,942 < 0,97. Bucket theo tenant là để **chặn tenant bất thường**, không phải để chia capacity; việc giữ tổng tải dưới capacity thuộc về `max_inflight`. Vì vậy rate = tải đỉnh bình thường của một tenant (8 req/s) + 25% dư = **10 req/s**. Một tenant ồn bị giữ ở 10/15,8 ≈ 63% capacity, phần còn lại vẫn đủ cho `shop` 5 req/s.
- **Burst 20** = 2 s tải ở rate 10, đủ hấp thụ cụm Poisson của tải 8 req/s (baseline: 137/137 request 200, `results/baseline.json`).
- **`max_inflight` = 16** là giới hạn chung bảo vệ capacity. Theo Little, ở đúng capacity L = λ·W ≈ 15,8 × 0,38 ≈ 6 request đang decode; cho thêm 10 request chờ thì request cuối chờ ≈ 10 / 15,8 ≈ 0,63 s + ~0,13 s TTFT ≈ 760 ms, vừa dưới 800 ms. Số đo xác nhận đó là mép: ở bậc 28 req/s, p95 TTFT = 769,2 ms và p99 = 819,6 ms (`results/ramp.csv`). Cap cao hơn sẽ đẩy cả p95 qua 800 ms; thấp hơn sẽ shed cả khi chưa đầy capacity.
- Kiểm chứng trong `results/fairness.json` và `results/fairness.requests.jsonl`: noisy được nhận 119 request trong 10 s (111 × 200 + 8 bị shed), gần đúng 10 × 10 + 20 burst; 186 request noisy bị 429 `tenant_rate_limit`.

**C2.** 503/429 sớm so với xếp hàng. Số từ `results/before/fairness.json` (starter) và `results/fairness.json` (bản nộp), noisy 30 req/s + shop 5 req/s trong 10 s:

| | shop good_rate | shop p95 TTFT | noisy good_rate | noisy status | tất cả good_rate |
|---|---|---|---|---|---|
| starter (xếp hàng chung) | 0,1111 | 9 424,2 ms | 0,0656 | 277×200, 28×429 (provider) | 0,0704 |
| bản nộp (bucket + shed) | **0,9722** | **553,0 ms** | 0,3574 | 111×200, 186×429 + 8×503 (gateway) | 0,4223 |

Cơ chế: provider chỉ phục vụ ~16 req/s, starter nhận cả 35 req/s, nên hàng đợi ở decode slot tăng ~19 request mỗi giây. Request nào vào sau cũng phải chờ cả đống trước nó: p50 TTFT 6,5 s. Gần như mọi request đều **thành công nhưng vô dụng**: starter có 313 request 200 nhưng chỉ 0,0704 đạt TTFT, tức provider đốt capacity cho câu trả lời đã trễ SLO. Chặn ở gateway gần như tức thời (`total_ms` của mọi request bị từ chối trong `results/fairness.requests.jsonl` là 0,0 ms, tức dưới độ phân giải 0,1 ms), không chiếm slot, nên hàng đợi không phình và request được nhận vẫn đạt SLO. Kể cả noisy cũng nhận được **nhiều** câu trả lời tốt hơn trước: ~109 (0,3574 × 305) so với ~20 (0,0656 × 305). Tổng good_rate tăng 0,0704 → 0,4223 dù bị từ chối nhiều hơn. Client nhận lỗi ngay thì có thể retry sau, chuyển hướng hoặc báo người dùng; request đứng 9 s trong hàng thì mất cả thời gian lẫn capacity. Giá phải trả: `should_shed` không biết tenant, nên 1/36 request `shop` bị shed (`status_codes` `{"200": 35, "503": 1}`) khi noisy lấp đầy in-flight. Ưu tiên theo tenant khi shed là bước cải tiến tiếp theo. Ở Phần D cùng hiệu ứng: bước 28 req/s, goodput starter sụp còn 3,17 req/s, bản nộp giữ ở mức đỉnh nhờ shed (xem D1).

**C3.** Token bucket khi gateway có nhiều replica:

- **Sai ở đâu.** Bucket nằm trong bộ nhớ từng process. 3 replica sau load balancer thì mỗi replica có bucket riêng 10 req/s + burst 20, nên tenant thực tế được 30 req/s + burst 60, gấp ba giới hạn và gần gấp đôi capacity provider (~16 req/s). Nếu chia nhỏ (3,3 req/s/replica) thì sai theo chiều ngược lại: load balancer không chia đều (sticky connection, replica mới khởi động), tenant bị 429 khi tổng vẫn dưới hạn. `max_inflight` cũng chỉ đếm theo replica, trong khi slot provider là chung.
- **Bản production cần:** (1) bucket dùng chung trong Redis, refill + kiểm + trừ trong **một script Lua** (`EVALSHA`) để nguyên tử; nếu GET rồi SET riêng thì hai replica đọc cùng số token và cùng cho qua (race). Lưu `tokens` + `ts` trong một hash có TTL, dùng giờ của Redis (`TIME`) để tránh lệch đồng hồ giữa replica. (2) **Giới hạn theo token LLM chứ không theo request**: provider tính ITPM/OTPM theo token (lab: 60 000 input token/phút/key, 429 + `retry-after`). Một request 8 000 token prompt nặng bằng ~100 request 72 token, nên bucket theo request vẫn để tenant gửi prompt dài làm cạn ITPM chung. Cần trừ trước theo `input_tokens` ước lượng + `max_tokens`, rồi điều chỉnh theo `gen_ai.usage.*` thật sau khi xong. (3) Hạn mức theo tenant cấu hình được (tier khác nhau), fail-open hay fail-closed khi Redis chết phải chọn rõ (tôi chọn fail-open kèm giới hạn cục bộ thô), và cảnh báo khi tỉ lệ 429 của một tenant tăng. (4) Admission theo tín hiệu chung: queue depth hoặc TTFT gần đây đo ở provider, không chỉ in-flight cục bộ.

## Phần D: Capacity, đầu gối, Little's law

**D1.** Đầu gối trước và sau. Nguồn: `results/before/ramp.csv` + `results/before/ramp_meta.json` (starter, chạy bằng `--out results/before`) và `results/ramp.csv` + `results/ramp_meta.json` (bản nộp). Tải open-loop Poisson chia đều 3 tenant, mỗi bậc 6 s.

| offered (req/s) | starter goodput | starter p95 TTFT | starter good_rate | bản nộp goodput | bản nộp p95 TTFT | bản nộp good_rate |
|---:|---:|---:|---:|---:|---:|---:|
| 4 | 3,5 | 152,9 | 1,0 | 3,5 | 152,7 | 1,0 |
| 8 | 6,33 | 177,1 | 1,0 | 6,33 | 177,8 | 1,0 |
| 12 | 11,83 | 371,1 | 1,0 | 11,83 | 370,6 | 1,0 |
| 16 | **17,5** | 557,0 | 1,0 | **17,5** | 554,6 | 1,0 |
| 20 | 9,67 | 1 323,8 | 0,5 | 17,33 | 730,8 | 0,8966 |
| 24 | 9,67 | 2 789,6 | 0,4 | 17,5 | 765,6 | 0,7241 |
| 28 | **3,17** | 4 802,0 | 0,1073 | **17,33** | 769,2 | 0,5876 |

```
goodput (req/s)   starter: ▁▂▄▇▄▄▁     bản nộp: ▁▂▄▇▇▇▇
offered (req/s)            4 8 12 16 20 24 28
```

`first_step_below_slo_rps` = 20 ở cả hai (bậc đầu tiên có `good_rate` < 0,99); `max_goodput_rps` = 17,5 ở cả hai. Đầu gối không dời, vì đó là giới hạn vật lý 6 slot. Cái thay đổi là **hình dạng sau đầu gối**. Starter xếp hàng mọi thứ: TTFT tăng tuyến tính theo độ dài hàng đợi, đến 28 req/s p95 = 4,8 s và goodput sụp còn 3,17 req/s (18% đỉnh), dù `success_rate` vẫn 1,0. Đó là congestion collapse: provider bận phục vụ request đã trễ. Bản nộp từ chối phần vượt bằng 503 shed khi in-flight ≥ 16 (ở ramp mỗi tenant ≤ 28/3 ≈ 9,3 req/s, dưới bucket 10 req/s, nên chỉ shedding tác động), nên p95 của request được nhận luôn < 800 ms và goodput ở 28 req/s = 17,33 = **99% `max_goodput_rps`** 17,5 (yêu cầu ≥ 80%). Đánh đổi: `success_rate` ở 28 req/s giảm còn 0,6045, nhưng phần lỗi đó là lỗi nhanh, client có thể retry sau, thay vì lỗi chậm.

**D2.** Kiểm Little's law `L = λ·W`:

- **Thời gian phục vụ.** Từ `results/baseline.requests.jsonl` (không có hàng đợi): W = trung bình `total_ms` = 379,6 ms; theo tham số model thì `main-large` giữ slot ≈ 0,12 s TTFT + 31 × 8 ms ≈ 0,37 s.
- **Thông lượng tối đa lý thuyết** với L = 6 slot luôn bận: λ_max = L / W = 6 / 0,380 ≈ **15,8 req/s** (16,3 nếu dùng 0,368 s chỉ phía provider).
- **So với đo.** `max_goodput_rps` = 17,5 (`results/ramp_meta.json`), cao hơn ~10%. Lý do là cách tính: `goodput_rps` = số request tốt / 6 s cửa sổ phát tải, nhưng `run_load` chờ mọi request xong, nên request đến cuối bậc được phục vụ sau giây thứ 6 mà vẫn chia cho 6 s. Ở bậc 16 req/s, Poisson sinh 105 request (17,5 req/s danh nghĩa) và hàng đợi còn xả tiếp sau cửa sổ. Ở bậc 20–28 goodput dừng quanh 17,33–17,5, đúng mức trần ≈ 16 cộng phần xả cuối bậc, nên số đo khớp lý thuyết.
- **Little cho hàng đợi.** Ở bậc 16 req/s, p50 TTFT 369,9 ms so với ~127 ms khi không tải, tức request chờ trung vị ~0,25 s. L trong gateway ≈ λ·W ≈ 17,5 × (0,37 + 0,25) ≈ 11 = 6 đang decode + ~5 đang chờ, dưới `max_inflight` 16 nên không shed (bậc này `success_rate` = 1,0). Ngược lại, giới hạn L ≤ 16 cho W_max ≈ 16 / 15,8 ≈ 1,0 s thời gian lưu, trong đó chờ tối đa ≈ (16 − 6) / 15,8 ≈ 0,63 s, khớp p95/p99 TTFT ở bậc 28 (769,2 / 819,6 ms; p99 vượt 800 một chút vì đúng ở mép cap).

**D3.** Số replica cho 60 req/s trong SLO:

- **Provider.** Một replica (6 slot) đạt tối đa ~15,8 req/s, nhưng ở gần 100% utilization thì đuôi TTFT sát ngưỡng (bậc 16: p95 554,6 ms; bậc 20: 730,8 ms). Tôi lên kế hoạch ở **~75% utilization ≈ 12 req/s/replica**, nơi đo được p95 370,6 ms, `good_rate` 1,0 và còn dư cho retry/jitter. 60 / 12 = 5 replica, **+1 dự phòng (N+1)** để chịu một replica sập hoặc đang deploy mà không vượt 15 req/s/replica: **6 replica provider (36 slot `main-large`)**.
- **Gateway** không phải nút cổ chai (chặn request < 1 ms, chỉ chuyển tiếp stream). Theo Little, ở 60 req/s với W ≈ 0,5 s thì L ≈ 30 request đồng thời. Chọn **3 replica gateway** (N+1 và qua nhiều zone), mỗi replica `max_inflight` ≈ 16 × 6 / 3 = 32 để tổng in-flight khớp 6 × 16 = 96 của 6 provider replica. Khi đó bucket tenant phải chuyển sang Redis (C3), nếu không giới hạn tenant bị nhân ba.
- **Giả định.** Phân phối prompt như lab (72 input token, 32 output token); tải Poisson, không có peak > 60 req/s; tenant phân bố đều. Quota ITPM: 60 req/s × 72 × 60 = 259 200 input token/phút; ở 20 req/s/tenant mỗi key cần 86 400 > 60 000 ITPM/key hiện tại, nên phải xin tăng quota hoặc chia key, nếu không 429 sẽ là nút cổ chai trước slot. Fallback `fallback-small` (12 slot, ~0,17 s/request ≈ 69 req/s/replica) gánh được toàn bộ 60 req/s ở chế độ degrade khi `main-large` sập, nên 1–2 replica fallback là đủ.

## Phần E: Cảnh báo, runbook, postmortem

**E1.** Ngưỡng và % budget mỗi rule (`submission/alerts.json`, kết quả `results/alerts.json`). Budget 30 ngày = 1% request; burn rate b trong cửa sổ T tiêu b × T / 30 ngày budget.

| Rule | severity | cửa sổ dài / ngắn | burn | % budget tiêu khi rule vừa đạt ngưỡng | Ý nghĩa |
|---|---|---|---:|---|---|
| `page-fast` | page | 60 / 5 phút | 14,4 | 14,4 × 1 h / 720 h = **2%** | cứ như vậy thì hết budget sau 720 / 14,4 = 50 h, cần người dậy ngay |
| `page-slow` | page | 360 / 30 phút | 6 | 6 × 6 h / 720 h = **5%** | hết budget sau 5 ngày, vẫn cần xử lý trong ca |
| `ticket-chronic` | ticket | 4 320 (3 ngày) / 360 phút | 1 | 1 × 72 h / 720 h = **10%** | đang tiêu đúng tốc độ hết budget cuối kỳ, mở ticket xử lý giờ hành chính |

Cửa sổ ngắn = 1/12 cửa sổ dài: cửa sổ dài lọc nhiễu (một spike 1 phút 5% chỉ đẩy burn 1 h lên ~0,08 + nền), cửa sổ ngắn làm rule **tắt** nhanh khi sự cố đã hết, thay vì kêu thêm cả giờ vì cửa sổ dài còn chứa lỗi cũ. Thời gian phát hiện cho error ratio e là t = (1 − SLO) / e × T_dài × b, khớp số đo:

| Sự cố (`results/alerts.json`) | error ratio | dự đoán | `page_delay_min` / `ticket_delay_min` | `budget_consumed` |
|---|---:|---|---:|---:|
| `fast_burn` | 0,25 | 0,01/0,25 × 60 × 14,4 = 34,6 phút | page 34 | 0,0466 |
| `slow_burn` | 0,08 | 0,01/0,08 × 360 × 6 = 270 phút | page 273 | 0,024 |
| `chronic` | 0,02 | 0,01/0,02 × 4 320 × 1 = 2 160 phút | ticket 2 200, **không** page | 0,1913 |
| `blip` | 0,30 × 3 phút | burn 1 h ≈ 0,3 × 3/60 / 0,01 = 1,5 < 14,4 | không page | 0,0029 |

`summary`: `fast_burn_paged` true, `slow_burn_paged` true, `chronic_ticketed` true, `chronic_paged` false, `blip_paged` false, `noise_pages` 0; `noise` = 0 cho cả ba rule. `blip` chỉ tiêu 0,29% budget nên không đáng đánh thức ai. `chronic` (burn 2) không đủ 6 để page nhưng tiêu 19% budget trong 3 ngày, đúng loại việc cần ticket. Đánh đổi đã biết: `page-fast` cần ~35 phút với lỗi 25%, khi đó đã tiêu ~0,0466 × 34/60 ≈ 2,6% budget (ước tính tuyến tính). Muốn nhanh hơn thì thêm rule cửa sổ 30 phút với burn cao hơn, chấp nhận rủi ro page nhiễu.

**E2.** Runbook: `page-fast` (burn > 14,4 ở cả 1 h và 5 phút)

*Triệu chứng.* Tỉ lệ request không thành công trên 14,4% budget/giờ, tức > 14,4% request lỗi; cứ đà này budget 30 ngày hết trong ~2 ngày. Người dùng thấy lỗi 5xx/429 hoặc trả lời chậm.

*Kiểm tra đầu tiên (≤ 5 phút):*
1. Dashboard SLO: burn 5 phút / 1 h / 6 h, budget còn lại. Burn 5 phút còn cao không (sự cố đang diễn ra hay đã tắt)?
2. Log JSON của gateway, nhóm theo `status` × `reason` × `tenant` trong 15 phút gần nhất:
   - `reason` = `provider_503` / `provider_504` / `provider_502` → lỗi phía provider; xem thêm `model`, `attempts` (≥ 3 = retry đã cạn).
   - `reason` = `breaker_open` → breaker `main-large` đang mở; kiểm tra `fallback` = true có tăng không và `fallback-small` có lỗi không.
   - `status` 429 + `reason` = `provider_429` → chạm ITPM của provider; `reason` = `tenant_rate_limit` → một tenant vượt bucket (xem `tenant` nào).
   - `reason` = `shed` → quá tải gateway; xem `inflight` và `ttft_ms` p95.
   - `ttft_ms`, `tpot_ms`, `total_ms` để phân biệt chậm do hàng đợi (TTFT tăng, TPOT không đổi) hay provider decode chậm (TPOT tăng).
3. Trace: span `chat main-large` có `status` ERROR, xem `http.response.status_code`, `gen_ai.response.model` (null = không model nào trả lời), `app.attempts`, `app.tenant`; lần theo `correlation_id`.
4. Trang trạng thái của provider và lịch deploy/đổi cấu hình gần đây (policy, key, quota).

*Giảm thiểu (theo thứ tự, mỗi bước chờ ~5 phút xem burn 5 phút):*
1. **Lỗi provider trên model chính** → xác nhận breaker đã mở và `fallback-small` gánh (`fallback` = true). Nếu breaker chưa mở vì lỗi không liên tiếp (ví dụ 25% 503), **chuyển cứng sang fallback**: đặt `primary_model` = `fallback-small` qua cấu hình và ghi nhận chất lượng đang degrade.
2. **Một tenant gây quá tải** (429 `tenant_rate_limit` hoặc `shed` tăng cùng một `tenant`) → siết `tenant_rate_per_s`/`tenant_burst` của tenant đó, hoặc tạm chặn key; bảo vệ `shop`/`bank` trước `batch`.
3. **429 từ provider** → giảm tải `batch` (dời sang giờ thấp điểm), xin nâng ITPM, tách key theo tenant.
4. **Quá tải chung** (`shed` cao, TTFT p95 > 800 ms ở mọi tenant) → scale provider/gateway theo D3; tạm hạ `max_tokens` để giảm thời gian giữ slot.
5. **Có deploy gần đây** → rollback trước, điều tra sau.

*Escalate:* sau 15 phút burn 5 phút vẫn > 14,4, hoặc budget còn < 50%, hoặc fallback cũng lỗi → gọi incident commander + on-call nền tảng LLM và mở ticket ưu tiên cao với provider (kèm `correlation_id`, mốc giờ, tỉ lệ 503). Nếu ảnh hưởng `bank` hoặc kéo dài > 1 h thì báo bộ phận CSKH và cập nhật trang trạng thái.

*Đóng:* burn 5 phút < 1 liên tục 30 phút, rule tự tắt, `fallback_share` về ~0 (đã chuyển lại model chính), không còn `breaker_open`. Ghi budget đã tiêu vào kênh sự cố và mở postmortem nếu tiêu > 2% budget hoặc phải degrade sang fallback.

**E3.** Postmortem sự cố `fast_burn` (không đổ lỗi)

*Tóm tắt.* Ngày 5 của kỳ SLO, 10:00–11:00 (phút 7 800–7 860 trong bản phát lại 30 ngày), 25% request tới agent CSKH thất bại trong 60 phút vào giờ cao điểm. `page-fast` bắn sau 34 phút. Sự cố tiêu **4,66%** error budget 30 ngày (`results/alerts.json`, `incidents.fast_burn.budget_consumed` = 0,0466).

*Tác động.* Khoảng 1/4 khách hỏi đáp CSKH trong 1 giờ nhận lỗi thay vì câu trả lời. Budget còn lại cho 25 ngày tiếp theo giảm tương ứng; không mất dữ liệu.

*Timeline (phút tính từ lúc bắt đầu).*
- T+0 (10:00): tỉ lệ lỗi từ nền 0,1% tăng lên 25%. Burn 5 phút vượt 14,4 gần như ngay; burn 1 h tăng dần.
- T+34: burn 1 h vượt 14,4, `page-fast` page on-call (đã tiêu ước tính ~2,6% budget).
- T+34 → T+45 (giả định): on-call theo runbook E2, thấy `reason` = `provider_503` trên `main-large`, `attempts` = 3, breaker không mở vì lỗi xen kẽ thành công; chuyển cứng sang `fallback-small`.
- T+60: tỉ lệ lỗi về nền; rule tắt sau khi cửa sổ 5 phút sạch.

*Nguyên nhân gốc (giả định).* Provider bị quá tải một phần trên `main-large` và trả 503 cho ~25% call. Ba lớp phòng thủ đều không đủ: retry 3 lần chỉ giảm lỗi nếu lỗi độc lập, mà khi provider quá tải thì lỗi tương quan theo thời gian; breaker cần 5 lỗi **liên tiếp** nên không mở ở 25%; fallback chỉ được dùng khi breaker mở hoặc model chính hết lượt.

*Điều làm tốt.* Cảnh báo nhiều cửa sổ page đúng sự cố, không có page nhiễu trong 30 ngày (`noise_pages` = 0). Runbook chỉ thẳng vào field `reason`/`model`/`attempts` nên chẩn đoán nhanh. Fallback đã sẵn sàng và chịu được toàn tải (12 slot).

*Cần cải thiện.* Phát hiện mất 34 phút, trong khi người dùng chịu lỗi ngay từ phút đầu. Breaker theo "N lỗi liên tiếp" không bắt được lỗi một phần. Chưa có cách chuyển fallback không cần người.

*Action items.*

| Việc | Chủ sở hữu | Hạn |
|---|---|---|
| Đổi breaker sang tỉ lệ lỗi trong cửa sổ trượt (ví dụ > 20% trong 20 call gần nhất) để tự chuyển fallback | Nhóm AI gateway | 2 tuần |
| Thêm rule page cửa sổ 30 phút / 2,5 phút với burn cao hơn, kiểm lại `noise_pages` = 0 bằng `lab.py burn` | SRE on-call lead | 1 tuần |
| Dashboard theo `reason` × `model` × `tenant` và `fallback_share` | SRE | 1 tuần |
| Thống nhất với provider kênh báo sự cố và SLA về tỉ lệ 503 | Quản lý nền tảng LLM | 1 tháng |

## Ghi chú dùng AI

Tôi dùng Claude Code (Claude Opus 5.5) làm trợ lý trong lab này. AI đọc đề và code harness, viết các hook trong `submission/policy.py` (retry/backoff, circuit breaker, token bucket, shedding), chạy các lệnh `lab.py` (mỗi bước Phần B lưu ở `results/steps/`, số "trước" lưu ở `results/before/`), chọn tham số bằng thử nghiệm; lượt `make all` cuối của AI phát hiện bucket 6 req/s làm hỏng baseline/chaos nên đã sửa lên 10 req/s (bằng chứng ở `results/steps/c0-tenant-rate-6/`), viết `alerts.json` và soạn bản nháp báo cáo này. Mọi con số trong báo cáo lấy từ tệp trong `results/` do `lab.py` sinh, không sửa tay. Tôi đã đọc lại, kiểm các số và lập luận, và chịu trách nhiệm về nội dung nộp.
