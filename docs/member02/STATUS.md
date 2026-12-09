# وضعیت نهایی عضو ۲ (پس از اصلاحات تأیید نهایی)

تاریخ: 2026-12-09  
شاخه کد: `feature/streaming`  
Worktree: `C:\hadoop\cdr-member2-wt`  
اسکرین: `docs/member02/evidence/screenshots/`

## حکم
سه مورد باقی‌ماندهٔ بازبینی نهایی (STR-04 Late Watermark، STR-06 Atomic Snapshot، STR-01/06 Kafka زنده) در کد و تست پیاده‌سازی شد.

## اصلاحات تأیید نهایی
| مورد | وضعیت | شواهد |
|---|---|---|
| STR-04 Late Data با Watermark پایدار بین Micro-batch | Done | `evidence/STR04_late_multibatch_watermark.txt` + late wired job |
| STR-06 نوشتن اتمیک Snapshot (temp + replace) | Done | `evidence/STR06_atomic_snapshot_crash.txt` |
| STR-01/06 Kafka زنده + Offset/Lag + Restart | Done | `evidence/STR01_STR06_kafka_live_local.json` + log |

## جزئیات فنی
1. **Late Data:** `PersistentWatermark` frontier را بین batchها نگه می‌دارد (`max_event_time − 3min`)؛ خروجی پذیرفته/رد در `late/_accepted` و `late/_batches`.
2. **Snapshot:** `atomic_write_json_lines` با فایل موقت + `os.replace`؛ crash روی `.tmp` فایل `part-current.json` را خراب نمی‌کند.
3. **Kafka:** Compose نفر اول (`ingestion/docker-compose.yml`) + produce DEV + `stream_job --source kafka` + restart همان checkpoint.

## Git
Commit: `e51a37c` (docs follow-up `53f8a13`)  
Push: `feature/streaming`  
PR به develop: https://github.com/ishirvani/cdr-streaming-platform/pull/3  
بدون push مستقیم به main/develop.
