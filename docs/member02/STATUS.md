# وضعیت نهایی عضو ۲ (پس از اصلاحات بازبینی)

تاریخ: 2026-12-09  
شاخه کد: `feature/streaming`  
Commit: `74ac5d1`  
Worktree: `C:\hadoop\cdr-member2-wt`

## حکم
همهٔ ۸ ایراد ضروری بازبینی در کد اصلاح و تست شد.  
گزارش تحویل با اسکرین: پکیج محلی `Member02_Delivery/01_Documentation/CDR_Member_02_Final_Report.html|.docx`

## اصلاحات
| ایراد | وضعیت |
|---|---|
| is_final مبتنی بر watermark | Done |
| Snapshot یکتا KPI/Alert | Done |
| Late raw در Job اصلی | Done |
| Kafka lineage در quarantine | Done |
| alert_id + upsert | Done |
| failOnDataLoss پیش‌فرض true | Done |
| Docker jars/data/checkpoint | Done |
| تست‌ها با exit ≠ 0 | Done |

## شواهد کلیدی
- DEV: KPI=400 ALERT=3
- STANDARD: KPI=20000 ALERT=6 (CELL0002 + CELL0004)
- Late wired / no duplicate KPI / alert upsert / Docker file-once: PASS
- Kafka live: نیاز به تونل SSH (پورت 9092)

## Git
Push روی `feature/streaming` — PR به `develop` (بدون push مستقیم به develop/main)
