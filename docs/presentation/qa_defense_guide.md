# Committee Q&A Defense Guide — Technical Tradeoffs & Architecture Justification

> **How to Use This Sheet:** Each question shows the **Primary Owner** who should step forward to answer, a **20-second Punchy Answer** (Egyptian Arabic), the **Deep Technical Justification**, and **Exact Codebase Evidence** to cite if the committee asks for proof.

---

## Section A: Architecture & Storage Choices (Gon)

### Q1. ليه استخدمتوا Delta Lakehouse ومستخدمتوش Analytical Database زي DuckDB؟
- **Primary Owner:** Gon
- **Punchy Answer (Egyptian Arabic):**
  > "DuckDB ممتاز جداً كـ Embedded In-Process OLAP على جهاز واحد، **لكن** المعمارية بتاعتنا فيها متطلبين بيكسروا DuckDB: أولاً **Concurrent Writers** (Spark Streaming بيكتب كل 5 ثواني وSpark Batch بيعمل `MERGE` يومياً على نفس جدول الـ Silver)، وDuckDB بيشتغل بـ Single-Writer File Lock. ثانياً محتاجين **Multi-Engine Zero-Copy Sharing** — يعني PySpark يكتب وTrino + dbt يقروا ويبنوا Gold فوق نفس الملفات بدون نسخ، ده غير إن Delta Lake جاهز يطلع Distributed على ADLS/S3 من غير حدود ذاكرة جهاز واحد."
- **Deep Technical Comparison:**

| Dimension | DuckDB | Delta Lakehouse (Our Choice) |
| :--- | :--- | :--- |
| **Execution Model** | Single-node embedded engine | Decoupled open storage + distributed compute (Spark + Trino) |
| **Concurrency** | Single-writer lock per DB file | Optimistic Concurrency Control + ACID `MERGE` + retry loops |
| **Streaming + Batch** | Not designed for 24/7 distributed streaming + batch writers on one table | Native Structured Streaming `foreachBatch` + Batch `MERGE` on same Silver table |
| **Scale Ceiling** | Bound by single-node RAM/disk | Designed for ~315M+ rows & horizontal Cloud Object Storage (ADLS/S3) |
| **Where DuckDB Wins** | Ad-hoc local analytics on static Parquet/CSV on 1 machine | *(Acknowledge fairly! Shows engineering maturity)* |

- **Codebase Evidence:** [docker-compose.yml](file:///D:/btc-market-analytics/docker-compose.yml), [delta.properties](file:///D:/btc-market-analytics/trino/etc/catalog/delta.properties), [batch_historical_ingest.py](file:///D:/btc-market-analytics/spark-jobs/batch_historical_ingest.py), [stream_bronze_to_silver.py](file:///D:/btc-market-analytics/spark-jobs/stream_bronze_to_silver.py)

---

### Q2. طب ليه Delta Lake بدل PostgreSQL أو Plain Parquet Data Lake؟
- **Primary Owner:** Gon
- **Punchy Answer (Egyptian Arabic):**
  > "**PostgreSQL** هي Row-Oriented OLTP؛ مع 315 مليون صف وتحليلات بتسحب أعمدة محددة على مدار سنين، الـ B-Tree Indexes والـ WAL بيعملوا بطء وتضخم ضخم. أما **Plain Parquet** فبيديك التخزين العمودي المفصول بس من غير ACID Transactions، يعني أي فشل في نص الكتابة يسيب ملفات فاسدة، ومفيهوش `MERGE` ولا Schema Enforcement. **Delta Lake** جمع الميزتين: تخزين Parquet مفصول + `_delta_log` يدينا ACID وSchema Validation وTime Travel."
- **Codebase Evidence:** [validate_silver_schema](file:///D:/btc-market-analytics/spark-jobs/batch_historical_ingest.py#L285-L310)

---

### Q3. ليه استخدمتوا Kafka في وضع KRaft (من غير ZooKeeper)؟ وليه مكتبناش من الـ WebSocket على Delta Lake مباشرة؟
- **Primary Owner:** Gon
- **Punchy Answer (Egyptian Arabic):**
  > "**KRaft** هي المعمارية الحديثة في Kafka 3.7 اللي شالت ZooKeeper، وده قلّل عدد الـ Containers والذاكرة ونقط الأعطال (Single Point of Failure).
  > أما ليه مكتبناش من الـ WebSocket على Delta مباشرة: أولاً عشان **Decoupling & Buffering** — لو Spark أو الـ Storage بطّأ، Kafka بيحفظ الداتا لمدة 24 ساعة في 3 Partitions بدل ما نخسر شمعات. ثانياً الكتابة المباشرة كل ثانية هتخلق آلاف الملفات الصغيرة وتضرب الأداء."
- **Codebase Evidence:** [docker-compose.yml](file:///D:/btc-market-analytics/docker-compose.yml#L51-L120)

---

### Q4. إيه اللي بيحصل لو اتصال Binance WebSocket فصل بعد 24 ساعة، أو Kafka اتملى، أو Docker عمل `stop` للـ Producer؟
- **Primary Owner:** Gon
- **Punchy Answer (Egyptian Arabic):**
  > "غطينا الـ 3 سيناريوهات في `kafka-streaming/producer/main.py`:
  > 1) Binance بتفصل كل 24 ساعة أو تبعت `!serverShutdown`، فاستخدمنا `tenacity` بـ Randomized Exponential Backoff عشان يرجع يتصل تلقائياً.
  > 2) لو طابور Kafka اتملى (`BufferError`)، دالة `_enqueue_with_backpressure` بتعمل `producer.poll(0)` وتدي تحكم للـ `asyncio` loop (`await asyncio.sleep`) عشان ما نوقعش الـ WebSocket Ping/Pong.
  > 3) وقت `SIGTERM` من Docker، بنلقط الإشارة، ندي الشمعة اللي في إيدنا مهلة تتبعت، وننفذ `producer.flush()` جوه الـ `stop_grace_period: 30s`."
- **Codebase Evidence:** [main.py](file:///D:/btc-market-analytics/kafka-streaming/producer/main.py#L74-L216), [docker-compose.yml](file:///D:/btc-market-analytics/docker-compose.yml#L142)

---

## Section B: Bronze Extraction & Integrity (Youssef)

### Q5. ليه بتحملوا Monthly وDaily Archives مع بعض مش Daily بس؟ وإزاي بتتعاملوا مع أول الشهر؟
- **Primary Owner:** Youssef
- **Punchy Answer (Egyptian Arabic):**
  > "على مدار 10 سنين، الملفات اليومية معناها أكتر من **3,650 ملف CSV** وHTTP Request، وده بيعمل Small Files ومجهود إدارة ضخم؛ فالأصح نستخدم Monthly ZIPs للشهور المقفولة (~120 ملف بس). المشكلة إن يوم 1 في الشهر الجديد بيكون ملف الشهر اللي فات لسه منزلش على Binance Vision. فحطينا **10-day Month-Boundary Grace Window**: لو HTTP `HEAD` رجع إن الشهري لسه مش موجود بننزل اليومي مؤقتاً، وأول ما الشهري ينزل، `_cleanup_superseded_daily_csvs` بتمسح ملفات اليومي المكررة أوتوماتيك."
- **Codebase Evidence:** [binance_historical_extract.py](file:///D:/btc-market-analytics/airflow/dags/scripts/binance_historical_extract.py#L41), [binance_historical_extract.py](file:///D:/btc-market-analytics/airflow/dags/scripts/binance_historical_extract.py#L311-L326)

---

### Q6. إزاي بتضمنوا إن مفيش ملف ناقص أو فاسد ينزل، وإن محدش يشغل Backfill لـ 10 سنين بالغلط؟
- **Primary Owner:** Youssef
- **Punchy Answer (Egyptian Arabic):**
  > "عندنا 4 طبقات حماية في `binance_historical_extract.py`:
  > 1) **SHA-256 Verification** قصاد ملف `.CHECKSUM` الرسمي.
  > 2) **Atomic `.tmp` Rename** جوه `_extract_verified_csv` فـ Spark مستحيل يقرا ملف نصه مفكوك.
  > 3) **Path-Traversal & 20 GB Zip-Bomb Guards** قبل فك الضغط.
  > 4) دالة `resolve_run_range` بتقفل أي تشغيل مجدول أو افتراضي (لما حد يدوس Run من غير ما يغير التواريخ) على نافذة آخر يومين بس `[today - 2d, today - 1d]`."
- **Codebase Evidence:** [binance_historical_extract.py](file:///D:/btc-market-analytics/airflow/dags/scripts/binance_historical_extract.py#L87-L130), [binance_historical_extract.py](file:///D:/btc-market-analytics/airflow/dags/scripts/binance_historical_extract.py#L221-L310)

---

## Section C: Silver Processing, Maintenance & Testing (Sabry)

### Q7. ليه حطيتوا `VACUUM` و`OPTIMIZE` جوه الـ Airflow DAG؟ وليه `VACUUM` أسبوعي (يوم الأحد) بـ Retention 168 ساعة مش يومي بـ 0 ساعة؟
- **Primary Owner:** Sabry
- **Punchy Answer (Egyptian Arabic):**
  > "ده سؤال أساسي في هندسة الـ Lakehouse:
  > - في Delta Lake، كل `MERGE` أو Streaming Micro-Batch بيكتب ملفات Parquet جديدة صغيرة ويسيب الملفات القديمة على الـ Disk.
  > - **`OPTIMIZE`** (بيشتغل يومياً على الـ `(year, month)` Partitions اللي اتعدلت بس) بيدمج الملفات الصغيرة لملفات ~128 MB عشان قراية Trino وSpark تفضل سريعة.
  > - **`VACUUM`** بيمسح الملفات القديمة اللي `_delta_log` مبقتش تشاور عليها عشان نوفر مساحة الـ Disk.
  > - **طب ليه `VACUUM` أسبوعي (`Sunday UTC`) وبـ `168 ساعة` (7 أيام)؟**
  >   أولاً: لو شغلت `VACUUM` بـ Retention 0 ساعة، ممكن يمسح ملف Parquet شغال عليه Trino Query أو Streaming Reader حالياً ويضرب `FileNotFoundException`!
  >   ثانياً: الـ 168 ساعة بتحفظ لنا **7 أيام Time Travel** نقدر نرجع بيهم لأي نسخة قبل كده لو حصلت مشكلة.
  >   ثالثاً: تشغيله أسبوعياً بدل يومياً بيوفر Overhead عمل File Listing على آلاف الملفات كل يوم، مع إمكانية تشغيله يدوياً بـ `run_vacuum=True`."
- **Codebase Evidence:** [daily_btc_batch_and_dbt.py](file:///D:/btc-market-analytics/airflow/dags/daily_btc_batch_and_dbt.py#L130-L175), [batch_historical_ingest.py](file:///D:/btc-market-analytics/spark-jobs/batch_historical_ingest.py#L520-L568)

---

### Q8. ليه فصلتوا `--initial-load` (Bulk Append) عن الـ `MERGE` اليومي في PySpark؟
- **Primary Owner:** Sabry
- **Punchy Answer (Egyptian Arabic):**
  > "لما تبدأ بجدول Silver فاضي وتحمل 10 سنين (~315 مليون صف)، لو عملت `MERGE` هتجبر Spark يعمل Target Scan وShuffle ضخم على الفاضي رغم إن مفيش داتا تتقارن أصلاً. فـ `--initial-load` بيعمل Bulk Append سريع بـ `resolve_shuffle_partitions` عالية.
  > أما بعد كده في التشغيل اليومي أو الـ Backfill، بنعمل **Partition-Pruned Change-Only `MERGE`**: بنحصر المقارنة في شهور الباتش (`target.year = ... AND target.month = ...`)، ومبنحدثش الصف إلا لو قيم الأعمدة اتغيرت فعلاً باستخدام `<=>` (Null-safe equality)."
- **Codebase Evidence:** [write_initial_silver_load](file:///D:/btc-market-analytics/spark-jobs/batch_historical_ingest.py#L442-L461), [write_to_silver_delta](file:///D:/btc-market-analytics/spark-jobs/batch_historical_ingest.py#L464-L518)

---

### Q9. إزاي بتضمنوا إن Spark Batch وSpark Streaming ميعملوش Conflict لما يكتبوا في نفس جدول الـ Silver؟
- **Primary Owner:** Sabry *(Ziad can add streaming side)*
- **Punchy Answer (Egyptian Arabic):**
  > "Delta Lake بيشتغل بـ **Optimistic Concurrency Control**. عشان مايفشلش الـ Job لو الاتنين لمسوا نفس الـ Partition في نفس اللحظة:
  > 1) العمليات دايماً Partition-Scoped (اليومي غالباً بيكتب في أيام/شهور قديمة والـ Streaming في الشهر الحالي، ففي أغلب الأوقات مفيش تعارض أصلاً).
  > 2) لو حصل تعارض وقت `MERGE` أو `OPTIMIZE`، عندنا **Exponential Backoff Retry** في الناحيتين: `_execute_with_delta_retry` في Batch و`MERGE_MAX_RETRIES = 5` في Streaming.
  > 3) في Airflow مانعين التداخل بتشغيل `max_active_runs=1`."
- **Codebase Evidence:** [batch_historical_ingest.py](file:///D:/btc-market-analytics/spark-jobs/batch_historical_ingest.py#L409-L440), [stream_bronze_to_silver.py](file:///D:/btc-market-analytics/spark-jobs/stream_bronze_to_silver.py#L201-L253)

---

### Q10. ليه استخدمتوا `DECIMAL(18,8)` بدل `DOUBLE`؟ وإزاي عالجتوا تغيير وحدة الوقت في بيانات Binance؟
- **Primary Owner:** Sabry
- **Punchy Answer (Egyptian Arabic):**
  > "في الداتا المالية والكريبتو (لحد 1 Satoshi = `0.00000001` BTC)، الـ `FLOAT` والـ `DOUBLE` بيعملوا Floating-Point Rounding Errors لما تجمع ملايين الصفقات. `DECIMAL(18,8)` بيدي دقة عشرية تامة.
  > وبالنسبة لوحدة الوقت: ملفات Binance التاريخية القديمة كانت بالـ **Milliseconds** والملفات من 2025 والـ WebSocket (`timeUnit=MICROSECOND`) بالـ **Microseconds**، فحولناهم ديناميكياً في Spark (`>= 10^14` قسمة على مليون، `>= 10^11` قسمة على ألف) وبنوحد `close_time` كبداية الثانية التالية."
- **Codebase Evidence:** [batch_historical_ingest.py](file:///D:/btc-market-analytics/spark-jobs/batch_historical_ingest.py#L313-L368), [stream_bronze_to_silver.py](file:///D:/btc-market-analytics/spark-jobs/stream_bronze_to_silver.py#L72-L113)

---

## Section D: Data Modeling, Trino & Gold dbt Layer (Ahmed)

### Q11. إزاي قدرتوا تحسبوا الـ Rolling Windows (14s RSI, 60s Volatility, 300s MA) على 315 مليون صف من غير OOM أو أخطاء عند منتصف الليل؟
- **Primary Owner:** Ahmed
- **Punchy Answer (Egyptian Arabic):**
  > "دي كانت من أصعب مشاكل الـ SQL في المشروع:
  > - لو عملنا `OVER (ORDER BY open_time)` من غير Partitioning، Trino هيحط الـ 315 مليون صف على Thread/Worker واحد ويضرب **OOM**.
  > - ولو قسمنا `PARTITION BY day` عادي، الـ Windows هتتقطع عند `00:00:00 UTC` وأول 360 ثانية في كل يوم هيتحسبوا غلط!
  > - **الحل في `fct_btc_klines_1s.sql`:** قسمنا الحسابات باليوم للتوازي، بس خدنا آخر **360 صف** من كل يوم وعملنالهم `UNION ALL` جوه بداية اليوم اللي بعده بـ Flag `is_output_row = FALSE` كـ Warm-up Context! وبعد حساب الـ Indicators بنفلتر `is_output_row = TRUE` ونطلع صفوف اليوم فقط. وفي التشغيل الـ Incremental بنقرا `max_open_time - 700 seconds` (360s تسخين + 300s إعادة كتابة) مع Partition Pruning على `year_month`."
- **Codebase Evidence:** [fct_btc_klines_1s.sql](file:///D:/btc-market-analytics/dbt-transformations/models/marts/fct_btc_klines_1s.sql#L18-L140), [fct_btc_klines_1s.sql](file:///D:/btc-market-analytics/dbt-transformations/models/marts/fct_btc_klines_1s.sql#L366-L379)

---

### Q12. ليه عملتوا Kimball Star Schema بـ Junk Dimension وRole-Playing Dimensions بدل One Big Table (OBT)؟
- **Primary Owner:** Ahmed
- **Punchy Answer (Egyptian Arabic):**
  > "تخيل تكرر 4 أعمدة نصوص زي `'Moderate Buying'` و`'Low / Squeeze'` مع 2 Booleans واسم اليوم واسم الشهر جوه 315 مليون صف في OBT — ده بيكبّر حجم الـ Parquet/Delta وبيبطّئ الـ `GROUP BY`.
  > فعملنا **`dim_market_regime` (Junk Dimension)** فيها الـ `5 × 5 × 4 × 3 × 2 × 2 = 1,200` تركيبة ممكنة مربوطة بـ Integer Surrogate Key واحد جوه الـ Fact.
  > وكمان **`dim_date` و`dim_time` (Role-Playing Dimensions)** مربوطين مرتين (`utc` و`eg` لتوقيت القاهرة) عشان نحلل بالسوق العالمي والسوق المصري من غير ما نعمل 4 جداول أبعاد منفصلة."
- **Codebase Evidence:** [dim_market_regime.sql](file:///D:/btc-market-analytics/dbt-transformations/models/marts/dim_market_regime.sql), [01_star_schema.drawio.svg](file:///D:/btc-market-analytics/docs/architecture_diagrams/01_star_schema.drawio.svg)

---

### Q13. ليه ربطتوا Spark بـ Trino عن طريق File Metastore + `system.register_table` مش Hive Metastore Server (HMS)؟ وليه مسجلتوش الجدول جوه الـ DAG code مباشرة؟
- **Primary Owner:** Ahmed
- **Punchy Answer (Egyptian Arabic):**
  > "تشغيل Standalone Hive Metastore محتاج JVM Container زيادة وBackend Database وSchema Migrations — ده Overhead غير مبرر في الـ Stack الحالي. Trino 440 بيدعم `hive.metastore=file` و`delta.register-table-procedure.enabled=true` على نفس الـ Shared Storage، فبنعمل Zero-Copy Read على ملفات Spark فوراً.
  > والأهم إننا حطينا `register_trino_silver_table` كـ **Airflow Task** بتعمل `SHOW TABLES` الأول وبعدين `CALL delta.system.register_table` بشكل Idempotent، مش في Top-Level الـ DAG file — عشان الـ Airflow Scheduler وهو بيعمل Parse للـ DAGs كل كام ثانية مايبعتش Queries لـ Trino."
- **Codebase Evidence:** [delta.properties](file:///D:/btc-market-analytics/trino/etc/catalog/delta.properties), [register_trino_silver.py](file:///D:/btc-market-analytics/airflow/dags/scripts/register_trino_silver.py)

---

### Q14. ليه استخدمتوا Astronomer Cosmos و`tag:full_scan` في الاختبارات؟
- **Primary Owner:** Ahmed
- **Punchy Answer (Egyptian Arabic):**
  > "بدون **Astronomer Cosmos (`DbtTaskGroup`)**، Airflow بيشوف `dbt run && dbt test` كـ `BashOperator` واحد أعمى؛ لو test واحد وقع بتعيد كل الـ Models من الأول. Cosmos بيفك كل Model وكل Test لـ Task مستقل جوه Airflow بالـ Dependencies بتاعته.
  > أما **`tag:full_scan`** فـ `unique` و`relationships` على جدول 315 مليون صف بيعملوا Full Table Scan يومياً؛ ففصلناهم بـ `tag:full_scan` عشان التشغيل اليومي يفضل سريع مع الإبقاء على `not_null` واختبارات الأسعار، ونقدر نشغل الفحص الشامل وقت ما نحب بـ `make dbt-test-full`."
- **Codebase Evidence:** [daily_btc_batch_and_dbt.py](file:///D:/btc-market-analytics/airflow/dags/daily_btc_batch_and_dbt.py#L315-L353), [marts_schema.yml](file:///D:/btc-market-analytics/dbt-transformations/models/marts/marts_schema.yml#L53-L141), [Makefile](file:///D:/btc-market-analytics/Makefile#L92-L96)

---

## Section E: Streaming, BI & Production Scale (Ziad)

### Q15. ليه عملتوا Lambda Architecture (Batch + Streaming) مش Streaming-Only (Kappa)؟ وإزاي بتمنعوا الـ Small Files في الـ Streaming؟
- **Primary Owner:** Ziad
- **Punchy Answer (Egyptian Arabic):**
  > "المصدر التاريخي للـ 10 سنين في Binance Vision هو Bulk ZIPs مش Kafka Stream، فكده كده محتاجين Batch Path — وكمان لو الـ Streaming وقف لأي سبب ساعة أو يوم، الـ Batch DAG تاني يوم بيعمل Reconciliation لنفس جدول الـ Silver بـ Idempotent `MERGE` من غير Duplicates.
  > وعشان نمنع الـ Small Files في `stream_bronze_to_silver.py` اللي بيكتب كل 5 ثواني: حطينا `COMPACT_EVERY_N_BATCHES = 20`، يعني كل 20 Micro-Batch الـ Streaming نفسه بيعمل `OPTIMIZE` أوتوماتيك على الـ Partitions اللي كتب فيها، ده غير الـ `OPTIMIZE` والـ `VACUUM` في الـ Batch DAG."
- **Codebase Evidence:** [stream_bronze_to_silver.py](file:///D:/btc-market-analytics/spark-jobs/stream_bronze_to_silver.py#L49), [stream_bronze_to_silver.py](file:///D:/btc-market-analytics/spark-jobs/stream_bronze_to_silver.py#L225-L238)

---

### Q16. إنتوا قولتوا الـ Architecture متصممة لـ 315 مليون صف بس الـ Demo شغال على شهور محدودة — إيه اللي هيتغير لو طلعنا Production على Cloud فعلياً؟
- **Primary Owner:** Ziad *(Gon can support)*
- **Punchy Answer (Egyptian Arabic):**
  > "الجميل في التصميم إن **الـ Business Logic والـ SQL والـ Spark Transformations مش هيتغيروا خالص**؛ التغيير هيكون في طبقة الـ Infra Configs بس:
  > 1) **Storage:** تبديل الـ Local Docker Volume بـ **ADLS Gen2 أو AWS S3** (عن طريق الـ Env Vars الجاهزة في `.env.example` و`--output-path`).
  > 2) **Compute & Catalog:** تشغيل Spark على Managed Cluster / Databricks، وترقية Trino File Metastore لـ **Unity Catalog أو AWS Glue / HMS**.
  > 3) **Orchestrator:** تحويل Airflow من `LocalExecutor` لـ `CeleryExecutor` أو `KubernetesExecutor`.
  > نفس كود `fct_btc_klines_1s.sql` و`batch_historical_ingest.py` معمول له Hardening وجاهز يشتغل على الـ 315 مليون صف بالكامل."
- **Codebase Evidence:** [.env.example](file:///D:/btc-market-analytics/.env.example), [batch_historical_ingest.py](file:///D:/btc-market-analytics/spark-jobs/batch_historical_ingest.py#L91-L133), [Makefile](file:///D:/btc-market-analytics/Makefile)
