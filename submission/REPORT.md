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

**B1.** Bảng trước/sau theo từng hook:

| Thay đổi | errors: success / p95 / amp | outage: success / p95 / amp | ratelimit: success / p95 / amp |
|---|---|---|---|
| starter (`results/before/chaos.json`) | _(điền)_ | _(điền)_ | _(điền)_ |
| _(điền)_ | _(điền)_ | _(điền)_ | _(điền)_ |

**B2.** Status được retry và lý do: _(điền)_

**B3.** Đánh đổi `retry-after` với TTFT ở `ratelimit`: _(điền)_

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
