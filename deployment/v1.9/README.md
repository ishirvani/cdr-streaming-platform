# بسته نصب پروژه CDR — V1.9

## وضعیت پذیرش
مبنای پذیرش این بسته، اجرای واقعی یک‌باره در محیط پروژه و تأیید مدیر پروژه پس از همان اجراست. بسته در محدوده همان اجرای پذیرفته‌شده، تأییدشده محسوب می‌شود. در این به‌روزرسانی، اجرای مجدد یا ادعای آزمون مستقل مطرح نیست. این پذیرش به‌تنهایی به معنی پذیرش Production، اجرای پیوسته Standard یا پذیرش مستقل HDFS و Kubernetes نیست.

## دامنه و پیش‌نیازها
ماشین اختصاصی Ubuntu 24.04 x86-64، Docker Engine و Compose v2 فعال، دسترسی Git، pip، Maven و Registry. پیشنهاد: ۴ هسته، ۱۶ گیگابایت RAM و ۴۰ گیگابایت فضای آزاد. اجرای دستی DEV روی ماشین جدید با ۲ هسته و ۱۱ گیگابایت RAM موفق بوده است. اجرای یکپارچه بسته نیز طبق تأیید مدیر پروژه یک‌بار انجام و پذیرفته شده است.

```bash
sudo apt-get update
sudo apt-get install -y git python3-venv openjdk-17-jdk-headless curl unzip iproute2
```

در صورت محدودیت Docker Hub، Mirror مورد اعتماد را تنظیم کنید. فایل CDR_DEV.zip و افزونه Grafana ClickHouse 4.25.0 را جداگانه تهیه کنید. هش افزونه کنترل می‌شود؛ مجوز بازتوزیع بررسی نشده است.

## نصب روی ماشین خام
```bash
bash install.sh /absolute/path/CDR_DEV.zip /absolute/path/grafana-clickhouse-datasource-4.25.0.linux-amd64.zip
```
نسخه مبنا ثابت است. Evaluator رسمی Kafka، Spark، Batch، ClickHouse و API را اجرا می‌کند و سپس Grafana نصب می‌شود. Compose موجود مخزن استفاده می‌شود. نصب روی محیط موجود متوقف می‌شود؛ داده‌ها حذف نمی‌شوند.

## دسترسی
مسیر Workspace در خروجی چاپ می‌شود. Grafana فقط روی localhost است. با SSH tunnel در صورت فعال بودن SSH:
```bash
ssh -L 3000:127.0.0.1:3000 USER@VM_IP
```
http://localhost:3000 ، کاربر admin و رمز خصوصی در grafana.env. بازه ۱ ژانویه ۲۰۲۶، ۰۰:۰۰ تا ۰۰:۲۰ UTC.
```bash
bash verify.sh /path/to/workspace
bash start-api.sh /path/to/workspace
```
API در پیش‌زمینه روی 18085؛ توقف با Ctrl+C. انتظار: ۱۰٬۰۰۰ تلاش، ۴۰۰ Cell KPI، ۸۰ Region KPI و ۳ هشدار.

## توقف و محدودیت‌ها
`bash stop.sh --confirm-lab` فقط کانتینرهای مشخص را متوقف می‌کند. Volume حذف نمی‌شود. در شکست نصب لاگ و Workspace را نگه دارید. admin.env، reader.secret و grafana.env محرمانه‌اند. Standard، HDFS و Kubernetes خارج از دامنه این نصب هستند. اجرای یکپارچه بسته و راه‌اندازی Grafana در همان اجرای مورد تأیید پذیرفته شده‌اند. آزمون مجدد در این بازنگری انجام نشده است. Standard، HDFS و Kubernetes خارج از دامنه این نصب هستند.

- [ایندکس V2.0](https://docs.google.com/document/d/1l8XqQVSBRbw706zZ-b3WdR_y9Ke-UoKhrItG2OC3hUs/edit)
- [راهنمای Linux](../../docs/QUICKSTART_LINUX.md)
- [راهنمای Grafana](../../dashboard/README.md)
