# Presentation Blueprint & Speaker Scripts — Bitcoinoo (BTC/USDT 1-Second Market Analytics Platform)

> **Deck File:** [Bitcoinoo_Final_Presentation.pptx](file:///D:/btc-market-analytics/docs/presentation/Bitcoinoo_Final_Presentation.pptx) *(19 Slides · 16:9 Dark Fintech Theme · Egyptian Arabic Speaker Notes embedded in Presenter View)*
> **Generator Script:** [build_presentation.py](file:///D:/btc-market-analytics/docs/presentation/build_presentation.py) *(Re-run anytime after dropping screenshots into `docs/presentation/screenshots/`)*
> **Total Runtime:** ~20m spoken + 3–4m Two-Stage Live Demo + Q&A
> **Slide Language:** English | **Spoken Script Language:** Egyptian Arabic (with exact English technical terms)

---

## Speaker Handover Flow (Matches Your 1 → 13 Presentation Outline)

1. **Gon** — Intro + **Sec 1** Problem Overview + **Sec 2** Proposed Solution & System Design *(Slides 1–4)*
2. **Youssef** — **Sec 3** Bronze Batch Extraction (List Gen, Duplicates & Hardening) *(Slide 5)*
3. **Sabry** — **Sec 4** PySpark Batch (Bronze Historical Data Dict + Cleaning & Delta Maintenance) *(Slides 6–7)*
4. **Gon** — **Sec 5** Bronze WebSocket Producer & Kafka KRaft *(Slide 8)*
5. **Ziad** — **Sec 6** PySpark Structured Streaming & Streaming Bronze Data Dict *(Slide 9)*
6. **Ahmed** — **Sec 7** Gold Layer (Star Schema, Testing, `tag:full_scan`, `daily_dag` Options, Cosmos, Backfill) + **Sec 8** Semantic Layer (dbt Metrics) *(Slides 10–12)*
7. **Ziad** — **Sec 9** Power BI Dashboard & Azure Cloud BI Hurdle *(Slide 13)*
8. **Ahmed** — **Sec 9.5** Cloud Migration to Azure & Final VM Specs *(Slide 14)*
9. **Gon** — **Sec 10** Git/GitHub Excellence, Kanban, Makefile, Docker Compose & README *(Slides 15–16)*
10. **Youssef** — **Sec 11** Future Enhancements *(Slide 17)*
11. **Ziad** — **Sec 12** Live Demo (Stage 1: Local Sample Run + Stage 2: Azure-Connected Power BI) *(Slide 18)*
12. **All Team** — **Sec 13** Questions & Discussion *(Slide 19)*

---

## Slides 1–4 — Gon (Intro, Problem Overview, Solution & System Design)

### Slide 1 — Title Slide (`Gon` · 0:30)
- **Slide Content:** Title (`Bitcoinoo — BTC/USDT 1-Second Market Analytics Platform`), Subtitle (`End-to-End Unified Batch + Real-Time Medallion Lakehouse`), 5-Member Ownership Strip, Core Stack Pills.
- **Speaker Script (Egyptian Arabic):**
  > "أهلاً بحضراتكم جميعاً. إحنا النهاردة بنقدم مشروع **Bitcoinoo** — منصة هندسة بيانات متكاملة لتحليل سوق البيتكوين (`BTC/USDT`) على مستوى **الثانية الواحدة**.
  > المنصة بتجمع بين الـ Real-Time Streaming والـ Historical Batch Processing في **Medallion Lakehouse Architecture** موحدة بتشتغل محلياً بـ Docker Compose أو على السحابة باستخدام Azure ADLS Gen2.
  > أنا **جون**، ومعايا **يوسف، صبري، أحمد، وزياد** — وكل واحد فينا هيتكلم عن الأجزاء اللي بناها في الـ Pipeline والقرارات والتحديات الهندسية اللي واجهتنا وحليناها."

### Slide 2 — [Section 1] Problem Overview: Why 1-Second BTC/USDT Analytics Is Hard (`Gon` · 1:15)
- **Slide Content:** 3 KPI cards (`1-Second Grain`, `~315M Rows Target`, `1 Closed Candle / Sec`) + 4 Concrete Challenges (Incompatible Dual Feeds, `ms → µs` Timestamp Shift, Overlap/Duplicates/Precision Drift, Rolling Windows without OOM/Midnight Reset) + Transparent Demo Scope Note.
- **Speaker Script (Egyptian Arabic):**
  > "خلينا نبدأ بالمشكلة الحقيقية اللي المشروع بيحلها. أي متداول أو محلل كمي محتاج يقارن حركة السعر دلوقتي بحركتها تاريخياً بنفس المقاييس. المشكلة إن الشموع الكبيرة زي الساعة واليوم بتخبي أحداث دقيقة جداً بتحصل جوه الثواني، زي الـ Flash Wicks والـ Volatility Spikes وتقلب ضغط الشراء والبيع.
  > لما قررنا نبني المنصة على مستوى الثانية الواحدة — يعني بنتكلم في حوالي **315 مليون صف** على مدار 10 سنين من 2017، بالإضافة لـ **86,400 شمعة جديدة كل يوم** — قابلنا 4 تحديات هندسية حقيقية:
  > 1) عندنا مصدرين مختلفين تماماً: ملفات CSV تاريخية من غير Headers من Binance Vision، قصاد WebSocket JSON لايف بيبعت تحديثات قبل ما الثانية تقفل.
  > 2) Binance غيرت وحدة الوقت من Milliseconds في البيانات القديمة لـ Microseconds من أول 2025 وفي الـ WebSocket، فلو متوحدتش الداتا هتبوظ.
  > 3) أي تعارض أو تداخل بين الـ Batch والـ Streaming ممكن يعمل تكرار، وكمان استخدام `DOUBLE` بيضيع الدقة العشرية في الكريبتو.
  > 4) حساب الـ Rolling Windows زي الـ 14s RSI والـ 60s Volatility على ملايين الصفوف يا إما يضرب OOM لو اتجمع على Worker واحد، يا إما يتصفر غلط عند منتصف الليل.
  > طبعاً للأمانة الهندسية: المعمارية متصممة للـ 315 مليون صف، وفي الـ Demo المحلي بنشغلها على عينة شهور محدودة مع البث المباشر عشان موارد الجهاز."

### Slide 3 — [Section 2] Proposed Solution & End-to-End Lakehouse Architecture (`Gon` · 1:15)
- **Visual:** `docs/presentation/assets/02_architecture_diagram.png` + Bronze/Silver/Gold summary strip.
- **Speaker Script (Egyptian Arabic):**
  > "الحل اللي صممناه في Bitcoinoo هو **Medallion Lakehouse Architecture** بتجمع بين مسارين (Lambda Architecture) بيتقابلوا في جدول Delta واحد:
  > - فوق في مسار الـ **Batch**: Airflow بيسحب ملفات Binance Vision ويتأكد من الـ Checksum، وبعدها PySpark Batch بينضفها ويدمجها في طبقة الـ Silver.
  > - تحت في مسار الـ **Speed (Real-Time)**: WebSocket Producer بيسحب الشمعات المقفولة فقط ويحطها في Kafka KRaft، ومنه Spark Structured Streaming بيعمل `MERGE` كل 5 ثواني في نفس جدول الـ Silver.
  > - الميزة الجوهرية إن التخزين مفصول وموحد — يعني نقدر نشغله Local على `./data` أو على **Azure ADLS Gen2 (`abfss://`)** بنفس الكود.
  > - ومن طبقة الـ Silver، Trino 440 مع dbt وAstronomer Cosmos بيبنوا الـ Gold Star Schema والـ MetricFlow Semantic Layer، واللي بيتعرضوا في النهاية على Power BI."

### Slide 4 — [Section 2] System Design Flow & Why Delta Lakehouse (`Gon` · 1:15)
- **Visual:** `docs/presentation/assets/03_system_design_diagram.png` + Comparison Matrix (`PostgreSQL` vs `DuckDB` vs `Delta Lakehouse`) + Architectural Contracts.
- **Speaker Script (Egyptian Arabic):**
  > "على الشمال هنا الـ **System Design** الكامل خطوة بخطوة: من مصدرين Binance لحد طبقة الـ Serving، مع توضيح الـ Ports والـ Security.
  > وعلى اليمين سؤال مهم دايماً بيتسأل: **ليه اخترنا Delta Lakehouse ومستخدمناش PostgreSQL أو DuckDB؟**
  > - **PostgreSQL** ممتاز كـ OLTP، لكن مع 315 مليون صف وColumn Scans بيحصل Index/WAL bloat وبطء.
  > - **DuckDB** أداة قوية جداً In-Process على جهاز واحد، **لكن** عندنا كاتبين في نفس الوقت (Spark Streaming كل 5 ثواني وSpark Batch يومياً بيعمل `MERGE` على نفس الجدول) وDuckDB بيشتغل بـ Single-Writer File Lock، غير إننا محتاجين Zero-Copy Sharing بين Spark وTrino.
  > - **Delta Lake** جمع لنا سرعة الـ Columnar Parquet مع ACID Transactions، والـ Retry على التعارض، وجاهزية الـ Cloud على ADLS Gen2.
  > **ودلوقتي يوسف هياخدنا في تفاصيل الـ Bronze Batch Extraction إزاي بنجيب الداتا التاريخية بأمان ومن غير تكرار...**"

---

## Slide 5 — Youssef (Bronze Batch Extraction)

### Slide 5 — [Section 3] Bronze Batch Extraction: List Generation, Deduplication & Hardening (`Youssef` · 1:45)
- **Slide Content:** `generate_file_list` (Monthly+Daily hybrid, 10-day grace HTTP `HEAD` fallback, Dynamic Task Mapping max 4, `TriggerDagRunOperator`) + Duplicate Handling (`_needs_processing`, `_cleanup_superseded_daily_csvs`) + 5 Safety Guards (`HTTPS allowlist`, `SHA-256`, `.tmp` atomic swap, 20 GB zip-bomb guard, `resolve_run_range` 2-day clamp).
- **Speaker Script (Egyptian Arabic):**
  > "شكراً يا جون. في الـ **Bronze Batch Extraction**، الهدف كان إننا نسحب الداتا التاريخية واليومية من Binance Vision بشكل أوتوماتيك وآمن تماماً من غير ما نحمّل ملفات ناقصة أو نكرر داتا.
  > أولاً في جزء الـ **List Generation** جوه `binance_historical_extract.py`: بدل ما ننزل ملف يومي لكل يوم على مدار 10 سنين (وده معناه أكتر من 3,650 ملف CSV صغير)، اعتمدنا على **Hybrid Strategy**: الشهور المقفولة بتسحب ملف شهري واحد، والشهر الحالي بيسحب ملفات يومية.
  > وطبعاً في أول كام يوم من الشهر الجديد أوقات ملف الشهر اللي فات بيكون لسه منزلش؛ فعملنا **10-Day Grace Window** بتعمل HTTP `HEAD` check — لو الملف الشهري لسه 404 بنسحب يومي مؤقتاً. وبعدين Airflow بيشغل Download Tasks بالتوازي بـ Dynamic Task Mapping (بحد أقصى 4 Tasks).
  > ثانياً في **معالجة التكرار والـ Hardening**: دالة `_needs_processing` بتتأكد الأول هل الـ CSV موجود وسليم (سواء Local أو على ADLS) عشان متنزلوش تاني، وأول ما الملف الشهري ينزل، دالة `_cleanup_superseded_daily_csvs` بتمسح ملفات اليومي بتاعة الشهر ده عشان ما يتقروش مرتين.
  > وكمان أأمنا التحميل بـ **SHA-256 checksum verification**، وفك الضغط في ملف `.tmp` الأول مع حماية من الـ **Zip-bombs** (بحد أقصى 20 GB) والـ Path Traversal، ودالة `resolve_run_range` اللي بتقفل التشغيل الافتراضي على آخر يومين بس عشان محدش يدوس Trigger بالخطأ ويسحب 10 سنين.
  > **وبمجرد ما الـ CSVs تنزل في Bronze، صبري هياخدنا إزاي شكلها وإزاي PySpark بينضفها...**"

---

## Slides 6–7 — Sabry (PySpark Batch & Bronze Historical Data Dictionary)

### Slide 6 — [Section 4] PySpark Batch (1/2): Bronze Historical Data Dictionary (`Sabry` · 1:00)
- **Slide Content:** Full 12-column `raw_binance_klines_historical` table + Why Strings in Bronze + The Mixed-Epoch Trap (`ms` vs `µs`).
- **Speaker Script (Egyptian Arabic):**
  > "شكراً يا يوسف. خلينا الأول نشوف شكل الداتا في طبقة الـ **Bronze التاريخية (`raw_binance_klines_historical`)** قبل ما PySpark يدخل عليها.
  > الملفات اللي بتنزل من Binance Vision بتكون CSVs من غير Header خالص، ومكونة من **12 عمود**. في الجدول قدامنا كل الأعمدة: `open_time` و`close_time` كـ `BIGINT`، والأسعار والأحجام (زي `open_price`, `high_price`, `low_price`, `close_price`, `base_asset_volume`, `quote_asset_volume`, وكميات الـ taker buy) كلها مقرية كـ `VARCHAR` / `StringType` في الأول.
  > ليه سبنا الأسعار والأحجام Strings ومستخدمناش `DOUBLE` أو `inferSchema`؟ أولاً لأن `inferSchema` هيعمل Pass زيادة يبطّئ القراية على ملايين الصفوف، وثانياً عشان نحمي الدقة العشرية لحد 8 أرقام عشرية قبل ما نحولها لـ `DECIMAL(18,8)`.
  > والفخ التاني في الـ Bronze هو الـ Epoch: الملفات القديمة قبل 2025 بتيجي بـ 13 رقم (Milliseconds)، والملفات الجديدة بـ 16 رقم (Microseconds)، وده اللي بنوحده ديناميكياً في خطوة التنضيف اللي هنشوفها في السلايد الجاية."

### Slide 7 — [Section 4] PySpark Batch (2/2): Cleaning Pipeline, Dual-Path Delta Writes & Maintenance (`Sabry` · 1:30)
- **Slide Content:** `transform_to_silver` (`ms/µs`, `+1s close_time`, `DECIMAL(18,8)`, OHLCV filters, single-pass `repartition`/`dropDuplicates`/`sortWithinPartitions`, `validate_silver_schema`) + `--initial-load` vs Partition-Pruned `<=>` `MERGE` + daily `OPTIMIZE` (128 MB) & weekly Sunday `VACUUM` (168h).
- **Speaker Script (Egyptian Arabic):**
  > "هنا في `batch_historical_ingest.py` بننفذ خطوة التنضيف والكتابة في Silver Delta Lake:
  > أولاً في `transform_to_silver`: بنوحد الـ `open_time` و`close_time` من Milliseconds أو Microseconds لـ UTC timestamps، وبنزود ثانية على `close_time` عشان يتطابق مع نهاية الشمعة. بعدين بنحوّل الـ 8 أعمدة المالية لـ `DECIMAL(18,8)` ونطبق فلاتر منطقية زي إن `high` أكبر من أو يساوي `open` و`close`، وإن الـ `taker_buy` ميتخطاش الحجم الكلي.
  > وللأداء، بنعمل `repartition` و`dropDuplicates(['open_time'])` و`sortWithinPartitions` في Shuffle واحد، وقبل أي كتابة، `validate_silver_schema` بيمنع أي Schema Drift.
  > ثانياً فصلنا الكتابة لمسارين: في التحميل الأولي (`--initial-load`) بنعمل Bulk Append سريع على جدول فاضي بدل ما ندفع تكلفة `MERGE` على 315 مليون صف. أما التشغيل اليومي والـ Backfills فبيعمل **Partition-Pruned Change-Only `MERGE`** — بيستخرج الشهور اللي اتغيرت بس ويحطها في شرط الـ `MERGE` وميحدثش الصف إلا لو القيم اتغيرت فعلاً (`<=>`)، مع Retry loop لو حصل تعارض مع الـ Streaming.
  > وأخيراً بعد كل باتش بنشغل `OPTIMIZE` على الـ Partitions المتأثرة عشان نوصل لحجم ملفات 128 MB، وبنشغل `VACUUM` أسبوعياً يوم الحد بـ Retention 168 ساعة (7 أيام) لحماية القراء وتوفير Time Travel.
  > **بكده خلصنا مسار الـ Batch Bronze لحد Silver. دلوقتي جون هياخدنا للمسار التاني: الـ Bronze WebSocket Producer وKafka...**"

---

## Slide 8 — Gon (Bronze WebSocket Producer & Kafka KRaft)

### Slide 8 — [Section 5] Bronze WebSocket Producer & Apache Kafka (KRaft) (`Gon` · 1:30)
- **Slide Content:** Why WebSockets > REST API + `tenacity` `wait_random_exponential` & error/backpressure/`SIGTERM` handling + Kafka 3.7 KRaft (`enable.idempotence=True`, 3 partitions, 24h retention).
- **Speaker Script (Egyptian Arabic):**
  > "في مسار الـ Real-Time، أول خطوة هي سحب الداتا اللايف في الـ Bronze باستخدام Python Async WebSocket Producer وKafka.
  > أول سؤال: **ليه فضلنا WebSockets على الـ REST API؟** لأنك لو عملت Polling بالـ REST API كل ثانية هتفتح HTTP Connections كتير وهتاخد Rate-Limit Ban من Binance، غير التأخير. الـ WebSocket اتصال واحد مفتوح Full-Duplex بيبعتلنا الداتا لحظياً بالـ Microsecond، وفيه Flag اسمه `k.x` بيعرفنا هل الشمعة قفلت ولا لسه — فإحنا بنفلتر `k.x == True` بس.
  > تاني نقطة هي الـ **Error Handling**: Binance بتفصل الاتصال إجباري كل 24 ساعة أو تبعت رسالة `!serverShutdown`. فاستخدمنا مكتبة **`tenacity`** بـ `wait_random_exponential(min=1, max=30)` عشان نرجع نتصل بـ Exponential Backoff عشوائي يمنع الضغط المفاجئ. ولو طابور Kafka اتملى (`BufferError`)، دالة `_enqueue_with_backpressure` بتعمل `poll(0)` وتسيب مساحة للـ `asyncio` loop عشان الـ WebSocket Ping/Pong ميفصلش. ووقت إيقاف الـ Container بـ `SIGTERM` بنعمل Graceful Flush خلال 30 ثانية عشان ولا شمعة تضيع.
  > أخيراً بنبعت الشمعات لـ **Apache Kafka 3.7 بوضع KRaft** (من غير ZooKeeper). الـ Producer متفعل عليه `enable.idempotence=True` عشان الـ Retries متعملش Duplicates، والـ Topic اسمه `prod.binance.btc_usdt_1s.v1` متقسم **3 Partitions** بـ **Retention 24 ساعة** تحمي الداتا لو Spark وقف لأي سبب.
  > **ودلوقتي زياد هياخدنا لـ PySpark Structured Streaming إزاي بيقرا من Kafka ويكتب في Silver...**"

---

## Slide 9 — Ziad (PySpark Structured Streaming & Streaming Bronze Dict)

### Slide 9 — [Section 6] PySpark Structured Streaming: Bronze Stream Dict & Scalable Ingestion (`Ziad` · 1:30)
- **Slide Content:** `raw_binance_klines_stream` dictionary (`e`, `E`, `s`, `k.t`, `k.T`, `k.i`, `k.f/L`, `k.o/h/l/c`, `k.v/q`, `k.n`, `k.x`, `k.V/Q`, `k.B`) + Why Spark Streaming > basic Kafka consumer script + `(year, month)` partitioning & auto-`OPTIMIZE`.
- **Speaker Script (Egyptian Arabic):**
  > "شكراً يا جون. دلوقتي نشوف الطرف التاني اللي بيسحب من Kafka في الـ Speed Layer وهو `spark-jobs/stream_bronze_to_silver.py`.
  > على الشمال عندنا الـ **Streaming Bronze Data Dictionary (`raw_binance_klines_stream`)**: الداتا بتوصل من Kafka كـ JSON Nested جوه Object اسمه `k`؛ أهمهم `k.t` و`k.T` بالـ Microseconds، والأسعار والأحجام `k.o, k.h, k.l, k.c, k.v, k.q`، وطبعاً `k.x` اللي بنفلتر عليه تاني للتأكيد (`k.x == True`).
  > **طب ليه استخدمنا PySpark Structured Streaming ومش مجرد Python Kafka Consumer عادي؟**
  > 1) الـ Consumer العادي محكوم بـ Process واحدة وPython GIL؛ لو حصل Backlog أو زودنا عملات في `SYMBOLS` هيتخنق. Spark بيتوزع أفقياً على الـ Workers وبيتحكم في الـ Backpressure بـ `maxOffsetsPerTrigger = 50,000`.
  > 2) Spark بيدينا Fault-Tolerant **Checkpointing**، فلو حصل Restart بيكمل من آخر Offset بالظبط.
  > 3) بنطبق نفس دالة `normalize_to_silver` والـ `DECIMAL(18,8)` اللي في الـ Batch عشان نضمن توحيد البيانات، وبنعمل `foreachBatch` ACID `MERGE` كل **5 ثواني** مع 5 محاولات Retry لو حصل تصادم مع الـ Batch.
  > 4) التقسيم بـ **`(year, month)`** بيخلّي الـ `MERGE` يلمس الشهر الحالي بس من غير ما يفتح الـ 10 سنين، وكل **20 Micro-Batch** بيشغل `OPTIMIZE` أوتوماتيك عشان يمنع تراكم الملفات الصغيرة. وبعدها DAG الـ Streaming بتشغل dbt كل دقيقة تودي الداتا للـ Gold.
  > **ودلوقتي أحمد هياخدنا لطبقة الـ Gold والـ Star Schema والـ Orchestration...**"

---

## Slides 10–12 — Ahmed (The Gold Layer & Semantic Layer)

### Slide 10 — [Section 7] The Gold Layer (1/2): Kimball Star Schema & Quantitative Metrics (`Ahmed` · 1:30)
- **Visual:** `docs/presentation/assets/01_star_schema.png` + Metrics & Windowing cards + Zero-Copy Trino Bridge bar.
- **Speaker Script (Egyptian Arabic):**
  > "شكراً يا زياد. في طبقة الـ Gold، صممنا البيانات على **Kimball Star Schema** في `dbt-transformations` فوق Trino 440.
  > عندنا في النص الـ Fact Table `fct_btc_klines_1s` على مستوى الثانية الواحدة ومقسمة شهرياً بـ `year_month`، وفيها كل الـ Common Metrics المحسوبة جاهزة: OHLCV، وكميات الشراء والبيع للميكرز والتيكرز، ومعاها مؤشرات كمية زي `log_return`، `candle_spread`، `avg_trade_size`، `buy_sell_imbalance`، `rsi_14_sec`، و`realized_volatility_60s`.
  > وحولها 3 Dimensions رئيسية:
  > 1) `dim_date` و`dim_time` كـ **Role-Playing Dimensions**: مربوطين مرتين (`utc` و`eg`) عشان التحليل بتوقيت UTC وتوقيت القاهرة من غير تكرار.
  > 2) **`dim_market_regime` (Junk Dimension)**: بدل ما نكرر 6 أعمدة تصنيفات في 315 مليون صف، جمعنا كل الـ 1,200 احتمال (`5×5×4×3×2×2` لـ RSI وImbalance وVolatility وSpread وFlags) في Integer Key واحد!
  > وأكبر تحدي حليناه في `fct_btc_klines_1s.sql`: عشان نحسب الـ Rolling Windows (14s, 60s, 300s) من غير OOM، قسمنا الحسابات باليوم، وحقنا آخر **360 صف** من كل يوم في بداية اليوم اللي بعده (`is_output_row = FALSE`) كـ Warm-up context عشان الحسابات متتصفرش عند منتصف الليل! وفي التشغيل الـ Incremental بنرجع 700 ثانية Lookback.
  > وربطنا Spark بـ Trino عن طريق File Metastore و`delta.system.register_table` في Task مستقلة من غير Hive Metastore Server تقيل ومن غير نسخ للداتا."

### Slide 11 — [Section 7] The Gold Layer (2/2): Testing, `full_scan`, `daily_dag` Options, Cosmos & Backfill (`Ahmed` · 1:30)
- **Visual:** `docs/presentation/screenshots/airflow_cosmos_dag.jpg` + 3 operational cards.
- **Speaker Script (Egyptian Arabic):**
  > "في السلايد دي بنشوف إزاي بندير طبقة الـ Gold والاختبارات في Airflow:
  > أولاً **Astronomer Cosmos (`DbtTaskGroup`)**: زي ما باين في السكرين شوت على الشمال، بدل ما نشغل dbt كـ Bash command واحد أعمى، Cosmos فكّ كل Model وكل Test لـ Airflow Task مستقلة بالـ Dependencies بتاعتها، فبنقدر نعمل Retry على مستوى الـ Model الواحد ونشوف الـ Lineage لايف.
  > ثانياً **الـ Testing وخاصية الـ `full_scan`**: عندنا اختبارات سريعة بتشتغل في كل تشغيل يومي زي `not_null` واختبارات الأسعار (`assert_positive_prices`, `assert_high_greater_than_low`)، وفحص الـ Freshness بتاع `MAX(fact_key)` في Trino. أما الاختبارات التقيلة اللي بتعمل Full Table Scan على 315 مليون صف زي `unique` و`relationships` فحطينالها Tag اسمه **`tag:full_scan`**؛ بنستبعدها في التشغيل اليومي ونشغلها بـ `DBT_RUN_FULL_SCAN_TESTS=true` أو `make dbt-test-full`.
  > ثالثاً الـ **DAG Options في `daily_btc_batch_and_dbt`**: عندنا 5 Parameters نقدر نتحكم بيهم من واجهة Airflow: `start_date`, `end_date`, `initial_load` (للتحميل الأولي السريع), `include_intraday` (لسحب شمعات النهاردة من REST API), و`run_vacuum` (لتشغيل الـ Vacuum يدوياً بدل يوم الحد).
  > وبكده الـ **Backfill** آمن تماماً: ندي التاريخ المطلوب، الـ DAG تسحب أو تعيد قراية CSVs، Spark يعمل Partition-Pruned MERGE، وdbt يحدث الـ Gold تلقائياً."

### Slide 12 — [Section 8] The Semantic Layer: dbt Metrics & MetricFlow for BI Users (`Ahmed` · 1:00)
- **Slide Content:** 6 Semantic Models + `metricflow_time_spine` + 16 Governed Metrics (`12 simple` + `4 derived`).
- **Speaker Script (Egyptian Arabic):**
  > "عشان نساعد مستخدمي الـ BI ونضمن إن مفيش اختلاف في حساب الـ KPIs بين SQL وPower BI وأي Notebook، بنينا **Semantic Layer** كاملة باستخدام **dbt MetricFlow**.
  > على الشمال عرفنا **6 Semantic Models** في `semantic_models.yml` بتغطي الـ Fact table والـ Role-Playing Dimensions بتوع التوقيتين (UTC وCairo) و`dim_market_regime`، ومعاهم `metricflow_time_spine` كـ Daily time spine.
  > وعلى اليمين عرفنا **16 Metric موحدين** في `metrics.yml`: 12 Simple Metrics زي أحجام التداول بالـ BTC والـ USDT، عدد الصفقات، متوسط الـ RSI، متوسط الـ Volatility، وأحجام الـ Taker Buy وSell؛ و4 Derived Metrics بتحسب المعادلات المشتقة زي `net_taker_volume_flow_btc` و`period_price_range` و`average_order_imbalance`.
  > النتيجة إن أي مستخدم BI أو أداة تحليلية بتسحب نفس التعريف المعتمد والموثق من مكان واحد.
  > **ودلوقتي زياد هياخدنا لطبقة الـ Power BI Dashboard والتحدي اللي واجهناه مع Azure Cloud BI...**"

---

## Slide 13 — Ziad (Power BI Dashboard & Azure BI Hurdle)

### Slide 13 — [Section 9] Power BI Dashboard & Solving the Azure Cloud BI Hurdle (`Ziad` · 1:15)
- **Visual:** `docs/power-bi-overview.png` + 15 DAX Measures + Azure Cloud BI Hurdle & Dual-Version Solution cards.
- **Speaker Script (Egyptian Arabic):**
  > "شكراً يا أحمد. في طبقة العرض النهائية، بنينا الـ **Power BI Dashboard** في `dashboard/BTC.pbix` فوق نفس الـ Star Schema بالظبط (`factTable`, `dimDate`, `dimTime`, `dimMarketRegime`) ومعاها **15 Custom DAX Measure** بتغطي السعر، تغير السعر، الـ RSI، الـ Volatility، وتدفق السيولة زي `Buy Pressure %`.
  > بس هنا واجهتنا مشكلة عملية مهمة مع **Azure Cloud BI**: Power BI Service (النسخة السحابية على الويب) مبيقدرش يتصل مباشرة بـ Trino + Delta Lake على VM خاصة من غير On-Premises Data Gateway وترخيص Pro/Fabric، وكمان ربط الـ Cloud Service بـ Delta Lake مباشرة كان عائق في الحسابات الطلابية.
  > فحلينا الموضوع بذكاء عملي: عملنا **نسختين Local من Power BI Desktop**:
  > 1) **نسخة Localhost**: مربوطة بـ Trino المحلي (`localhost:8082`) عشان نشتغل بيها Offline وفي Demo العينة المحلية.
  > 2) **نسخة Azure Cloud**: مربوطة مباشرة بـ Azure Cloud Storage / الـ VM بتاعتنا، فبنفتحها محلياً ونستعرض داتا الـ Cloud الحية بكل الـ Slicers والـ Visuals من غير Gateway.
  > **ودلوقتي أحمد هيكلمنا عن رحلة الـ Cloud Migration على Azure والـ VM اللي استقرينا عليها...**"

---

## Slide 14 — Ahmed (Cloud Migration & VM Specs)

### Slide 14 — [Section 9.5] Cloud Migration to Azure: ADLS Gen2, Hurdles & Final VM Specs (`Ahmed` · 1:30)
> **Editable Note:** The slide currently displays `Standard_D4s_v5` (4 vCPUs, 16 GB RAM, 128 GB Premium SSD) and the per-service memory budget from `docs/azure_deployment_guide.md`. If your final Azure VM SKU differed, update `build_presentation.py` around Slide 14 and re-run it.
- **Speaker Script (Egyptian Arabic):**
  > "هنا بنستعرض رحلة الـ **Cloud Migration** على Microsoft Azure وإزاي نقلنا الـ Stack من اللابتوب للـ Cloud.
  > بمجرد تغيير `STORAGE_BACKEND=adls` في `.env`، المنصة كلها بتحوّل مسارات Bronze وSilver وGold وCheckpoints وTrino Metastore على **Azure ADLS Gen2 (`abfss://`)** بنفس الكود.
  > بس النقل مكانش سهل؛ واجهنا 4 عقبات رئيسية:
  > 1) **Hierarchical Namespace (HNS)**: لازم يتفعل وقت إنشاء الـ Storage Account، لأن Blob Storage العادي مبيشغلش بروتوكول `abfss://`.
  > 2) **توصيل 3 Engines مختلفين بـ ADLS**: ظبطنا `hadoop-azure:3.3.4` لـ Spark، وعملنا `trino/entrypoint.sh` يحقن مفاتيح Azure في Trino وقت التشغيل، وكتبنا `adls_storage.py` لـ Airflow.
  > 3) **الشبكة والأمان**: فتح بورتات Airflow وTrino وSpark بأمان عن طريق Azure NSG IP Allowlists أو SSH Tunneling، وتوليد Fernet Key جديد.
  > 4) **ضغط الذاكرة (RAM Contention)**: تشغيل أكتر من 10 Containers مع بعض كان بيعمل OOM على الـ VMs الصغيرة.
  > عشان كده استقرينا على **Azure VM `Standard_D4s_v5`** بمواصفات **4 vCPUs · 16 GB RAM · 128 GB Premium SSD** بنظام Ubuntu LTS في نفس الـ Region بتاعة ADLS، ومتوزع عليها الذاكرة زي ما واضح في الجدول (مع إمكانية الترقية لـ `Standard_D8s_v5` 32 GB لو هنعمل Backfill للـ 10 سنين كاملين)، واتأكدنا من الاتصال بـ `make verify-adls`.
  > **ودلوقتي جون هيعرض لنا شغل الـ Software Engineering Excellence في Git وGitHub وDocker وMakefile...**"

---

## Slides 15–16 — Gon (Engineering Excellence: GitHub, Kanban, Makefile, Docker & README)

### Slide 15 — [Section 10] Engineering Excellence (1/2): Git, GitHub Governance & Kanban (`Gon` · 1:00)
> **Screenshot Drop-Zone Guide:** Drop optional PNGs into `docs/presentation/screenshots/` with these exact names and re-run `python docs/presentation/build_presentation.py` to auto-embed them:
> - `github_kanban.png` (GitHub Projects Kanban Board)
> - `github_pr_template.png` (PR with Data Engineering Guardrails checklist & approval)
> - `github_codeowners.png` (`.github/CODEOWNERS` & Issue Templates)
> - `pytest_lint_checks.png` (`make test` & `make lint` terminal pass)
- **Speaker Script (Egyptian Arabic):**
  > "المشروع ده مكناش بنكتب فيه كود وبس؛ إحنا أدارناه بمعايير **Software Engineering** محترمة من أول يوم على Git وGitHub:
  > - فرضنا `.github/CODEOWNERS` بحيث مفيش أي كود يدخل `main` من غير Code Review.
  > - عملنا **Issue Templates** منظمة للـ Bug Reports والـ Feature Requests عشان كل مهمة يتحدد فيها المطلوب والـ Acceptance Criteria واسم الـ Branch.
  > - والـ **Pull Request Template** فيه Checklist إلزامي للـ Data Engineering Guardrails: هل الأسعار `DECIMAL(18,8)`؟ هل التوقيت UTC 1-second؟ هل الـ Streaming بيفلتر `k.x == true`؟ وهل `make lint` و`make test` نجحوا؟
  > - وكل المهام موثقة ومتابعة على **GitHub Projects Kanban Board** خطوة بخطوة زي ما هو موضح في الصور."

### Slide 16 — [Section 10] Engineering Excellence (2/2): Makefile, Docker Compose & README (`Gon` · 1:00)
> **Optional Screenshot:** Drop `github_readme_docker.png` into `docs/presentation/screenshots/` and re-run `build_presentation.py`.
- **Speaker Script (Egyptian Arabic):**
  > "وبنفس المستوى من الاحترافية بنينا الـ Infrastructure والـ Documentation:
  > - في `docker-compose.yml`، فصلنا الخدمات لـ **5 Profiles** (`streaming`, `batch`, `orchestration`, `analytics`, `full-stack`) مع YAML Anchors عشان منكررش الإعدادات، وHealthchecks لكل خدمة، و`stop_grace_period: 30s` للـ Producer.
  > - وعشان أي مطور يشغّل المنصة في دقايق، عملنا **`Makefile`** بيختصر كل الأوامر المعقدة في Shortcut واحد: `make init && make build && make up-full`، وكمان أوامر جاهزة لـ `make verify-adls` و`make test` و`make lint` و`make dbt-test`.
  > - ووثقنا المشروع بالكامل في `README.md` شامل بالـ Diagrams التفاعلية، ومعاها Data Dictionaries لكل طبقة.
  > **ودلوقتي يوسف هيكلمنا عن التحسينات المستقبلية اللي مخططين لها...**"

---

## Slide 17 — Youssef (Future Enhancements)

### Slide 17 — [Section 11] Future Enhancements & Production Roadmap (`Youssef` · 1:00)
- **Slide Content:** 4 Cards — (1) Bronze CSV → Gzip (`.csv.gz`) Compression Post-Ingestion, (2) Full GitHub Actions CI/CD, (3) Multi-Symbol (`SYMBOLS`) & Catalog Upgrade (Unity/HMS), (4) Predictive ML & Real-Time Alerts.
- **Speaker Script (Egyptian Arabic):**
  > "شكراً يا جون. بالنسبة للتحسينات المستقبلية (**Future Enhancements**) اللي خططنا لها عشان نرفع المنصة لمستوى Enterprise الكامل:
  > 1) **ضغط ملفات الـ Bronze CSVs لـ Gzip (`.csv.gz`) بعد استخدامها**: بمجرد ما PySpark Batch ينضف الـ CSV ويدمجه في Silver، نقدر نضغط الـ CSV في الخلفية كـ `.csv.gz` — ده هيوفر من 70% لـ 85% من مساحة الـ Disk أو ADLS مع الحفاظ على الداتا الخام كـ Audit trail.
  > 2) **تفعيل CI/CD كامل بـ GitHub Actions**: أي Pull Request يتفتح يشغّل `make lint` و`make test` و`dbt compile` أوتوماتيك، ولما يتعمل Merge على `main` يبني الصور ويرفع التحديثات على الـ Azure VM تلقائياً.
  > 3) **التوسع لعملات تانية وترقية الـ Catalog**: إحنا أصلاً مجهزين `SYMBOLS` كـ Array في الـ Producer، فنقدر نضيف `ETHUSDT` و`SOLUSDT`، ونرقّي Trino File Metastore لـ Unity Catalog أو Hive Metastore لإدارة الصلاحيات.
  > 4) **نماذج Machine Learning والتنبيه اللحظي**: نستخدم Features طبقة الـ Gold في تدريب نماذج تتنبأ بالـ Volatility Spikes ونبعت Alerts فورية.
  > **ودلوقتي زياد هياخدنا في الـ Live Demo العملي...**"

---

## Slide 18 — Ziad (Two-Stage Live Demo)

### Slide 18 — [Section 12] Live Demo: Local Sample Run & Azure-Connected Power BI (`Ziad` · 0:30 intro + 3–4m Demo)
- **Visual:** Stage 1 (Local Sample Run) + Stage 2 (Azure-Connected Power BI Launch) + `trino_gold_query.png` preview.
- **Speaker Script (Egyptian Arabic):**
  > "ودلوقتي ننتقل للـ **Live Demo** العملي على خطوتين:
  > **الخطوة الأولى — تشغيل محلي على عينة داتا (Local Sample Run):**
  > - هنفتح Airflow على `localhost:8085` ونشوف الـ 3 DAGs شغالين، ونشغل عينة تاريخية محدودة في `daily_btc_batch_and_dbt` ونتابع الـ Cosmos Task Group.
  > - هنبص سريعاً على Spark Master UI (`:8081`) والـ Live Streaming Producer، وننفذ Query مباشر على Trino (`:8082`) يربط `fct_btc_klines_1s` مع `dim_date` و`dim_market_regime`.
  > **الخطوة الثانية — فتح الـ Power BI المربوط بـ Azure Cloud Storage:**
  > - هنفتح نسخة Power BI Desktop المربوطة مباشرة بـ Azure Cloud Storage / الـ VM بتاعتنا، ونجرب الـ Slicers على الـ Market Regimes والتوقيت عشان نشوف تفاعل كل الرسوم البيانية والـ KPIs لايف.
  > *(ابدأ الـ Demo دلوقتي)*"

---

## Slide 19 — All Team (Questions & Discussion)

### Slide 19 — [Section 13] Thank You & Questions (`All Team` · 0:15)
- **Speaker Script (Egyptian Arabic):**
  > "شكراً جداً لحسن استماعكم ووقتكـم. إحنا الخمسة — **جون، يوسف، صبري، أحمد، وزياد** — جاهزين دلوقتي نستقبل أسئلة حضراتكم ونناقش أي تفاصيل تقنية في المعمارية أو الكود."
