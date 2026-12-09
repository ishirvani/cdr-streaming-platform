# وضعیت نهایی عضو ۲ (پس از اصلاحات بازبینی)

تاریخ: 2026-12-09  
شاخه کد: `feature/streaming`  
Worktree: `C:\hadoop\cdr-member2-wt`

## اصلاحات بازبینی (ضروری)
| ایراد | وضعیت |
|---|---|
| STR-06 is_final بر اساس watermark | Done — نه all-true کور |
| STR-06 snapshot یکتا / بدون double-count | Done — `part-current` + `part-finalized` |
| STR-04 late raw در Job اصلی | Done — `late/_batches` |
| STR-02 حفظ Kafka lineage | Done — quarantine/late |
| STR-05 alert_id + upsert | Done — `alerts/part-finalized` |
| STR-01 failOnDataLoss مشخص | Done — پیش‌فرض true + CLI/env |
| Docker ورودی/خروجی/JAR/checkpoint | Done — compose smoke PASS |
| تست‌ها با exit code واقعی | Done — `streaming.tests._check` |

## شواهد لوکال 2026-12-09
| تست | نتیجه | مسیر |
|---|---|---|
| Fixture 1/1/3 | PASS exit0 | `evidence/STR03_fixture.txt` |
| KPI no duplicate | PASS | unit test |
| Alert upsert + alert_id | PASS | unit test |
| Lineage in quarantine | PASS | unit test |
| Late wired in stream_job | PASS late_rows=51 | stream_job log |
| stream_job file once | PASS KPI=80 unique | `evidence_stream_job_file_once.txt` |
| Checkpoint restart/replay | PASS | `evidence/STR06_*.txt` |
| main DEV | KPI=400 ALERT=3 | `evidence_main_dev.txt` |
| main STANDARD | KPI=20000 ALERT=6 CELL0002+CELL0004 | `evidence_main_standard.txt` |
| Docker file-once | PASS KPI=75 late=50 | `evidence/DOCKER_file_once.txt` |
| Kafka عضو ۱ | مسدود — پورت 9092 بسته (تونل لازم) | نیاز به SSH tunnel |

## اسکرین (لازم از کاربر)
بعد از این commit اسکرین تازه بگیرید (لیست در README پروژه / پیام تحویل).  
Kafka اسکرین فقط بعد از تونل.

## PR
اصلاحات روی `feature/streaming` → Pull Request جدید به `develop` (بدون push مستقیم به develop/main).
