# CDR Streaming Platform

پروژه پایانی بوت‌کمپ: پردازش CDR از ورودی خام تا KPI و داشبورد.

## معماری هدف (هنوز پیاده‌سازی نشده)
Raw gzip + Manifest → Kafka → Spark Structured Streaming → ClickHouse → FastAPI → Dashboard

مسیر مستقل: Raw → Spark SQL Batch → Reconciliation / Backfill → ClickHouse. آزمایش HDFS و Kubernetes جداگانه است.

## مالکیت و شاخه‌ها
| عضو | شاخه | مسیرها | تسک‌ها |
|---|---|---|---|
| 1 | `feature/ingestion` | `infra/`, `ingestion/` | ING-01..06 |
| 2 | `feature/streaming` | `streaming/` | STR-01..06 |
| 3 | `feature/batch-storage` | `storage/`, `batch/`, `reconcile/` | BAT-01..06 |
| 4 | `feature/api-ops` | `api/`, `dashboard/`, `ci/`, `k8s/`, `.github/` | OPS-01..06 |

`develop` شاخه ادغام و `main` نسخه پایدار است. تغییرات مشترک در `contracts/` و فایل Compose با هماهنگی تیم انجام شود. برای قواعد کار به [CONTRIBUTING.md](CONTRIBUTING.md) مراجعه کنید.

## وضعیت
این مخزن فقط اسکلت اولیه است. هیچ سرویس، قرارداد نهایی، Pipeline اجرایی یا داده واقعی در آن وجود ندارد. هر عضو باید README بخش خود را با دستور اجرا، نسخه ابزارها، تست و وابستگی تکمیل کند. Compose مشترک در `infra/compose.yaml` توسط عضو ۱ ایجاد خواهد شد.

داده واقعی، فایل‌های حجیم، Secret، Checkpoint و خروجی‌های اجرا در Git قرار نگیرند. گزارش اجرای واقعی در Google Drive اختصاصی عضو ثبت شود.
