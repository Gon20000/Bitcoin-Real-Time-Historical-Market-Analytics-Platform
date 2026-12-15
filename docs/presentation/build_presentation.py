"""Build the 19-slide Bitcoinoo (BTC/USDT 1-Second Market Analytics) presentation.

Generates ``docs/presentation/Bitcoinoo_Final_Presentation.pptx`` with:
- Dark Fintech Lakehouse theme (16:9 widescreen, 13.333" x 7.5")
- Embedded rasterized architecture, system design, star schema, Airflow Cosmos,
  Trino query, and Power BI visuals (auto-preserving aspect ratios)
- Auto-detection of optional GitHub / Docker screenshots in
  ``docs/presentation/screenshots/`` with styled drop-zone placeholders when absent
- Complete Egyptian Arabic speaker scripts (with English technical terms and
  speaker handoff cues) embedded in Presenter View notes on all 19 slides.
"""

from __future__ import annotations

from pathlib import Path

from PIL import Image
from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Inches, Pt

BASE_DIR = Path(__file__).resolve().parent
DOCS_DIR = BASE_DIR.parent
ASSETS_DIR = BASE_DIR / "assets"
SCREENSHOTS_DIR = BASE_DIR / "screenshots"
OUTPUT_PPTX = BASE_DIR / "Bitcoinoo_Final_Presentation.pptx"

SLIDE_W = 13.333
SLIDE_H = 7.5

# Theme Colors (Dark Fintech Lakehouse)
C_BG = RGBColor(0x0B, 0x11, 0x20)
C_CARD = RGBColor(0x11, 0x1C, 0x33)
C_CARD_ALT = RGBColor(0x16, 0x23, 0x3E)
C_BORDER = RGBColor(0x26, 0x3A, 0x5E)
C_BTC = RGBColor(0xF7, 0x93, 0x1A)
C_CYAN = RGBColor(0x00, 0xAD, 0xD4)
C_EMERALD = RGBColor(0x10, 0xB9, 0x81)
C_VIOLET = RGBColor(0x8B, 0x5C, 0xF6)
C_ROSE = RGBColor(0xF4, 0x3F, 0x5E)
C_AZURE = RGBColor(0x38, 0xBD, 0xF8)
C_TEXT = RGBColor(0xF8, 0xFA, 0xFC)
C_SUB = RGBColor(0xCB, 0xD5, 0xE1)
C_MUTED = RGBColor(0x94, 0xA3, 0xB8)
C_DARK_TEXT = RGBColor(0x0F, 0x17, 0x2A)
C_LIGHT_CARD = RGBColor(0xF8, 0xFA, 0xFC)
C_TBL_HEAD = RGBColor(0x1E, 0x29, 0x3B)
C_TBL_EVEN = RGBColor(0x13, 0x1F, 0x38)
C_TBL_ODD = RGBColor(0x0F, 0x19, 0x2E)

FONT_SANS = "Segoe UI"
FONT_MONO = "Consolas"

SPEAKER_COLORS = {
    "Gon": C_BTC,
    "Youssef": C_CYAN,
    "Sabry": C_EMERALD,
    "Ahmed": C_VIOLET,
    "Ziad": C_AZURE,
    "All Team": C_BTC,
}


def set_bg(slide, color: RGBColor = C_BG) -> None:
    fill = slide.background.fill
    fill.solid()
    fill.fore_color.rgb = color


def add_rect(
    slide,
    x: float,
    y: float,
    w: float,
    h: float,
    *,
    fill: RGBColor | None = C_CARD,
    line: RGBColor | None = C_BORDER,
    line_width: float = 1.0,
    rounded: bool = True,
    dash: bool = False,
):
    shape_type = MSO_SHAPE.ROUNDED_RECTANGLE if rounded else MSO_SHAPE.RECTANGLE
    shp = slide.shapes.add_shape(shape_type, Inches(x), Inches(y), Inches(w), Inches(h))
    if rounded:
        try:
            shp.adjustments[0] = 0.04
        except Exception:
            pass
    if fill is not None:
        shp.fill.solid()
        shp.fill.fore_color.rgb = fill
    else:
        shp.fill.background()
    if line is not None:
        shp.line.color.rgb = line
        shp.line.width = Pt(line_width)
        if dash:
            from pptx.enum.dml import MSO_LINE

            shp.line.dash_style = MSO_LINE.DASH
    else:
        shp.line.fill.background()
    return shp


def add_textbox(
    slide,
    x: float,
    y: float,
    w: float,
    h: float,
    text: str = "",
    *,
    size: int = 13,
    bold: bool = False,
    color: RGBColor = C_TEXT,
    font: str = FONT_SANS,
    align: PP_ALIGN = PP_ALIGN.LEFT,
    valign: MSO_ANCHOR = MSO_ANCHOR.TOP,
    margin: float = 0.04,
):
    tb = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    tf = tb.text_frame
    tf.word_wrap = True
    tf.vertical_anchor = valign
    tf.margin_left = Inches(margin)
    tf.margin_right = Inches(margin)
    tf.margin_top = Inches(margin)
    tf.margin_bottom = Inches(margin)
    if text:
        p = tf.paragraphs[0]
        p.alignment = align
        run = p.add_run()
        run.text = text
        run.font.name = font
        run.font.size = Pt(size)
        run.font.bold = bold
        run.font.color.rgb = color
    return tb


def add_bullets(
    slide,
    x: float,
    y: float,
    w: float,
    h: float,
    items: list[tuple[str, str]],
    *,
    title_color: RGBColor = C_TEXT,
    body_color: RGBColor = C_SUB,
    size: int = 12,
    space_after: int = 5,
    bullet_char: str = "▸ ",
    accent_color: RGBColor = C_BTC,
):
    """Add rich bullets where each tuple is (bold_lead, rest_text)."""
    tb = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    tf = tb.text_frame
    tf.word_wrap = True
    tf.margin_left = Inches(0.04)
    tf.margin_right = Inches(0.04)
    tf.margin_top = Inches(0.02)
    tf.margin_bottom = Inches(0.02)

    for idx, (lead, body) in enumerate(items):
        p = tf.paragraphs[0] if idx == 0 else tf.add_paragraph()
        p.space_after = Pt(space_after)
        p.line_spacing = 1.12

        if bullet_char:
            r_b = p.add_run()
            r_b.text = bullet_char
            r_b.font.name = FONT_SANS
            r_b.font.size = Pt(size)
            r_b.font.bold = True
            r_b.font.color.rgb = accent_color

        if lead:
            r_l = p.add_run()
            r_l.text = lead + (" " if body else "")
            r_l.font.name = FONT_SANS
            r_l.font.size = Pt(size)
            r_l.font.bold = True
            r_l.font.color.rgb = title_color

        if body:
            r_t = p.add_run()
            r_t.text = body
            r_t.font.name = FONT_SANS
            r_t.font.size = Pt(size)
            r_t.font.bold = False
            r_t.font.color.rgb = body_color
    return tb


def add_pill(
    slide,
    x: float,
    y: float,
    w: float,
    h: float,
    text: str,
    *,
    fill: RGBColor = C_CARD_ALT,
    line: RGBColor = C_BTC,
    text_color: RGBColor = C_TEXT,
    size: int = 10,
    bold: bool = True,
    font: str = FONT_SANS,
):
    shp = add_rect(slide, x, y, w, h, fill=fill, line=line, line_width=1.0)
    try:
        shp.adjustments[0] = 0.5
    except Exception:
        pass
    tf = shp.text_frame
    tf.word_wrap = True
    tf.vertical_anchor = MSO_ANCHOR.MIDDLE
    tf.margin_left = Inches(0.06)
    tf.margin_right = Inches(0.06)
    tf.margin_top = Inches(0.01)
    tf.margin_bottom = Inches(0.01)
    p = tf.paragraphs[0]
    p.alignment = PP_ALIGN.CENTER
    r = p.add_run()
    r.text = text
    r.font.name = font
    r.font.size = Pt(size)
    r.font.bold = bold
    r.font.color.rgb = text_color
    return shp


def add_card_header(
    slide,
    x: float,
    y: float,
    w: float,
    h: float,
    title: str,
    *,
    accent: RGBColor = C_BTC,
    fill: RGBColor = C_CARD,
    title_size: int = 14,
):
    card = add_rect(slide, x, y, w, h, fill=fill, line=C_BORDER, line_width=1.0)
    add_rect(
        slide,
        x + 0.02,
        y + 0.02,
        w - 0.04,
        0.055,
        fill=accent,
        line=None,
        rounded=False,
    )
    add_textbox(
        slide,
        x + 0.14,
        y + 0.10,
        w - 0.28,
        0.34,
        title,
        size=title_size,
        bold=True,
        color=accent,
    )
    return card


def add_chrome(
    slide,
    slide_num: int,
    total_slides: int,
    section_badge: str,
    title: str,
    subtitle: str,
    speaker: str,
) -> None:
    set_bg(slide, C_BG)
    sp_color = SPEAKER_COLORS.get(speaker, C_BTC)

    # Top accent bar
    add_rect(slide, 0, 0, SLIDE_W, 0.06, fill=sp_color, line=None, rounded=False)

    # Section Pill
    add_pill(
        slide,
        0.45,
        0.22,
        1.15,
        0.32,
        section_badge,
        fill=C_CARD_ALT,
        line=sp_color,
        text_color=sp_color,
        size=10,
    )

    # Title & Subtitle
    add_textbox(
        slide,
        1.70,
        0.16,
        9.15,
        0.44,
        title,
        size=21,
        bold=True,
        color=C_TEXT,
    )
    if subtitle:
        add_textbox(
            slide,
            1.70,
            0.57,
            9.30,
            0.28,
            subtitle,
            size=11,
            color=C_MUTED,
        )

    # Speaker Ownership Pill
    add_pill(
        slide,
        11.00,
        0.22,
        1.88,
        0.34,
        f"Speaker: {speaker}",
        fill=C_CARD_ALT,
        line=sp_color,
        text_color=C_TEXT,
        size=10,
    )

    # Divider line
    add_rect(
        slide,
        0.45,
        0.90,
        SLIDE_W - 0.90,
        0.015,
        fill=C_BORDER,
        line=None,
        rounded=False,
    )

    # Footer
    add_rect(
        slide, 0.45, 7.12, SLIDE_W - 0.90, 0.01, fill=C_BORDER, line=None, rounded=False
    )
    add_textbox(
        slide,
        0.45,
        7.15,
        8.5,
        0.28,
        "Bitcoinoo · BTC/USDT 1-Second Market Analytics Platform",
        size=9,
        color=C_MUTED,
    )
    add_textbox(
        slide,
        11.2,
        7.15,
        1.68,
        0.28,
        f"Slide {slide_num} / {total_slides}",
        size=9,
        bold=True,
        color=C_MUTED,
        align=PP_ALIGN.RIGHT,
    )


def add_image_fitted(
    slide,
    img_path: Path,
    box_x: float,
    box_y: float,
    box_w: float,
    box_h: float,
    *,
    bg_card: RGBColor | None = None,
    border: RGBColor | None = C_BORDER,
    pad: float = 0.08,
):
    """Place an image inside (box_x, box_y, box_w, box_h) preserving aspect ratio."""
    if bg_card is not None:
        add_rect(
            slide, box_x, box_y, box_w, box_h, fill=bg_card, line=border, line_width=1.0
        )
    with Image.open(img_path) as im:
        px_w, px_h = im.size
    avail_w = max(0.2, box_w - 2 * pad)
    avail_h = max(0.2, box_h - 2 * pad)
    scale = min(avail_w / px_w, avail_h / px_h)
    w = px_w * scale
    h = px_h * scale
    x = box_x + (box_w - w) / 2.0
    y = box_y + (box_h - h) / 2.0
    return slide.shapes.add_picture(
        str(img_path), Inches(x), Inches(y), width=Inches(w), height=Inches(h)
    )


def add_screenshot_slot(
    slide,
    filename: str,
    x: float,
    y: float,
    w: float,
    h: float,
    label: str,
    hint: str,
    accent: RGBColor = C_CYAN,
):
    candidate = SCREENSHOTS_DIR / filename
    if candidate.exists():
        add_image_fitted(
            slide, candidate, x, y, w, h, bg_card=C_CARD_ALT, border=accent, pad=0.06
        )
        return
    add_rect(
        slide, x, y, w, h, fill=C_CARD_ALT, line=accent, line_width=1.25, dash=True
    )
    add_pill(
        slide,
        x + 0.14,
        y + 0.14,
        w - 0.28,
        0.30,
        label,
        fill=C_CARD,
        line=accent,
        text_color=accent,
        size=10,
    )
    add_textbox(
        slide,
        x + 0.16,
        y + 0.54,
        w - 0.32,
        h - 0.66,
        f"Drop screenshot:\ndocs/presentation/screenshots/{filename}\n\n{hint}",
        size=9,
        color=C_SUB,
        align=PP_ALIGN.CENTER,
        valign=MSO_ANCHOR.MIDDLE,
    )


def add_styled_table(
    slide,
    x: float,
    y: float,
    w: float,
    h: float,
    headers: list[str],
    rows: list[list[str]],
    col_widths: list[float],
    *,
    header_bg: RGBColor = C_TBL_HEAD,
    font_size: int = 10,
    mono_cols: set[int] | None = None,
):
    mono_cols = mono_cols or set()
    table_shape = slide.shapes.add_table(
        len(rows) + 1, len(headers), Inches(x), Inches(y), Inches(w), Inches(h)
    )
    tbl = table_shape.table
    for i, cw in enumerate(col_widths):
        tbl.columns[i].width = Inches(cw)

    def style_cell(
        cell,
        text: str,
        bg: RGBColor,
        fg: RGBColor,
        bold: bool,
        font: str,
        sz: int,
        align=PP_ALIGN.LEFT,
    ):
        cell.fill.solid()
        cell.fill.fore_color.rgb = bg
        cell.vertical_anchor = MSO_ANCHOR.MIDDLE
        cell.margin_left = Inches(0.07)
        cell.margin_right = Inches(0.07)
        cell.margin_top = Inches(0.03)
        cell.margin_bottom = Inches(0.03)
        tf = cell.text_frame
        tf.word_wrap = True
        p = tf.paragraphs[0]
        p.alignment = align
        r = p.add_run()
        r.text = text
        r.font.name = font
        r.font.size = Pt(sz)
        r.font.bold = bold
        r.font.color.rgb = fg

    for c_idx, head in enumerate(headers):
        style_cell(
            tbl.cell(0, c_idx), head, header_bg, C_BTC, True, FONT_SANS, font_size
        )

    for r_idx, row in enumerate(rows):
        bg = C_TBL_EVEN if r_idx % 2 == 0 else C_TBL_ODD
        for c_idx, val in enumerate(row):
            is_mono = c_idx in mono_cols
            fg = C_CYAN if is_mono else (C_TEXT if c_idx == 0 else C_SUB)
            style_cell(
                tbl.cell(r_idx + 1, c_idx),
                val,
                bg,
                fg,
                c_idx == 0,
                FONT_MONO if is_mono else FONT_SANS,
                font_size - 1 if is_mono else font_size,
            )
    return table_shape


def set_notes(slide, script_text: str) -> None:
    notes_slide = slide.notes_slide
    notes_slide.notes_text_frame.text = script_text.strip()


def build_deck() -> None:
    prs = Presentation()
    prs.slide_width = Inches(SLIDE_W)
    prs.slide_height = Inches(SLIDE_H)
    blank_layout = prs.slide_layouts[6]
    total_slides = 19

    # =========================================================================
    # SLIDE 1 — Title Slide (Gon)
    # =========================================================================
    s1 = prs.slides.add_slide(blank_layout)
    set_bg(s1, C_BG)
    add_rect(s1, 0, 0, SLIDE_W, 0.10, fill=C_BTC, line=None, rounded=False)
    add_pill(
        s1,
        0.65,
        0.65,
        3.25,
        0.36,
        "GRADUATION / CAPSTONE DEFENSE",
        fill=C_CARD_ALT,
        line=C_BTC,
        text_color=C_BTC,
        size=10,
    )
    add_textbox(
        s1,
        0.65,
        1.18,
        12.0,
        1.05,
        "Bitcoinoo — BTC/USDT 1-Second\nMarket Analytics Platform",
        size=36,
        bold=True,
        color=C_TEXT,
    )
    add_textbox(
        s1,
        0.65,
        2.52,
        11.8,
        0.55,
        "End-to-End Unified Batch + Real-Time Medallion Lakehouse (Local Docker & Azure ADLS Gen2)",
        size=17,
        color=C_CYAN,
    )

    # Team strip
    add_rect(s1, 0.65, 3.40, 12.03, 1.35, fill=C_CARD, line=C_BORDER)
    add_textbox(
        s1,
        0.85,
        3.52,
        11.6,
        0.30,
        "ENGINEERING TEAM & LAYER OWNERSHIP",
        size=10,
        bold=True,
        color=C_MUTED,
    )
    team = [
        ("Gon", "Architecture, Streaming Producer, Kafka, GitHub & Infra", C_BTC),
        ("Youssef", "Bronze Batch Extract, Hardening & Roadmap", C_CYAN),
        ("Sabry", "PySpark Batch Cleaning, Delta Writes & Maintenance", C_EMERALD),
        ("Ahmed", "Gold Star Schema, Trino, dbt, Cosmos, MetricFlow & Cloud", C_VIOLET),
        ("Ziad", "PySpark Streaming, 1m Gold DAG, Power BI & Live Demo", C_AZURE),
    ]
    for i, (name, role, col) in enumerate(team):
        cx = 0.82 + i * 2.36
        add_rect(s1, cx, 3.88, 2.24, 0.74, fill=C_CARD_ALT, line=col)
        add_textbox(
            s1,
            cx + 0.08,
            3.92,
            2.08,
            0.28,
            name,
            size=12,
            bold=True,
            color=col,
            align=PP_ALIGN.CENTER,
        )
        add_textbox(
            s1,
            cx + 0.06,
            4.20,
            2.12,
            0.38,
            role,
            size=8,
            color=C_SUB,
            align=PP_ALIGN.CENTER,
        )

    # Tech Stack Pills
    add_textbox(
        s1,
        0.65,
        5.10,
        12.0,
        0.30,
        "CORE TECHNOLOGY STACK",
        size=10,
        bold=True,
        color=C_MUTED,
    )
    stack = [
        "Binance Spot WS & Vision",
        "Kafka 3.7 KRaft",
        "PySpark 3.5",
        "Delta Lake 3.1",
        "Airflow 2.10 + Cosmos",
        "Trino 440",
        "dbt Core + MetricFlow",
        "Azure ADLS Gen2",
        "Power BI",
    ]
    for idx, tech in enumerate(stack):
        row = idx // 5
        col_i = idx % 5
        px = 0.65 + col_i * 2.42
        py = 5.48 + row * 0.48
        add_pill(
            s1,
            px,
            py,
            2.28,
            0.38,
            tech,
            fill=C_CARD_ALT,
            line=C_BORDER,
            text_color=C_TEXT,
            size=10,
        )

    add_textbox(
        s1,
        0.65,
        6.95,
        12.0,
        0.30,
        "Speaker 1: Gon   ·   19 Slides · 13 Sections + Live 2-Stage Demo",
        size=10,
        color=C_MUTED,
    )
    set_notes(
        s1,
        "أهلاً بحضراتكم جميعاً. إحنا النهاردة بنقدم مشروع Bitcoinoo — منصة هندسة بيانات متكاملة لتحليل سوق البيتكوين (BTC/USDT) على مستوى الثانية الواحدة.\n"
        "المنصة بتجمع بين الـ Real-Time Streaming والـ Historical Batch Processing في Medallion Lakehouse Architecture موحدة بتشتغل محلياً بـ Docker Compose أو على السحابة باستخدام Azure ADLS Gen2.\n"
        "أنا جون، ومعايا يوسف، صبري، أحمد، وزياد — وكل واحد فينا هيتكلم عن الأجزاء اللي بناها في الـ Pipeline والقرارات والتحديات الهندسية اللي واجهتنا وحليناها.",
    )

    # =========================================================================
    # SLIDE 2 — Section 1: Problem Overview (Gon)
    # =========================================================================
    s2 = prs.slides.add_slide(blank_layout)
    add_chrome(
        s2,
        2,
        total_slides,
        "01 · PROBLEM",
        "Problem Overview: Why 1-Second BTC/USDT Analytics Is Hard",
        "Hourly/daily candles hide microstructure signals — unifying live & historical 1s feeds creates real data engineering problems.",
        "Gon",
    )

    kpis = [
        (
            "1-Second Grain",
            "Microstructure Visibility",
            "Captures flash wicks, liquidity squeezes & order-flow flips hidden in 1h/1d bars.",
            C_BTC,
        ),
        (
            "~315M Rows Target",
            "10 Years (2017–2026)",
            "Growing by +86,400 closed candles/day (~2.6M rows/month in local demo runs).",
            C_CYAN,
        ),
        (
            "1 Closed Candle / Sec",
            "Strict Uniqueness Contract",
            "Zero double-counting or unfinished intra-second ticks across Batch + Streaming.",
            C_EMERALD,
        ),
    ]
    for idx, (val, sub, desc, col) in enumerate(kpis):
        kx = 0.45 + idx * 4.18
        add_card_header(s2, kx, 1.06, 4.02, 1.50, val, accent=col, title_size=18)
        add_textbox(
            s2, kx + 0.14, 1.50, 3.74, 0.28, sub, size=11, bold=True, color=C_TEXT
        )
        add_textbox(s2, kx + 0.14, 1.78, 3.74, 0.70, desc, size=10, color=C_SUB)

    add_card_header(
        s2,
        0.45,
        2.74,
        12.43,
        3.45,
        "4 Core Engineering Challenges We Had to Solve",
        accent=C_ROSE,
        title_size=14,
    )
    add_bullets(
        s2,
        0.65,
        3.22,
        12.0,
        2.85,
        [
            (
                "1. Incompatible Dual Data Sources:",
                "Binance Vision delivers headerless bulk ZIP/CSVs (historical), while Binance Spot WebSocket emits nested JSON with open/unclosed intra-second updates (k.x = false).",
            ),
            (
                "2. Timestamp Resolution Shift (ms → µs):",
                "Binance switched epochs from 13-digit milliseconds (pre-2025) to 16-digit microseconds (2025+ & WS timeUnit=MICROSECOND); naive parsing corrupts dates or drops records.",
            ),
            (
                "3. Overlap, Duplicates & Precision Drift:",
                "Historical daily/monthly backfills overlap with live WebSocket ticks; float/DOUBLE types lose Satoshi-level decimal precision (0.00000001 BTC).",
            ),
            (
                "4. Rolling Windows at Scale Without OOM:",
                "Computing 14s RSI, 60s realized volatility, and 300s baselines over millions of rows causes single-worker OOMs if unpartitioned, or midnight resets if naively partitioned by day.",
            ),
        ],
        size=12,
        space_after=8,
        accent_color=C_ROSE,
    )

    add_rect(s2, 0.45, 6.32, 12.43, 0.66, fill=C_CARD_ALT, line=C_BTC)
    add_textbox(
        s2,
        0.62,
        6.40,
        12.1,
        0.50,
        "Scope Transparency: The entire codebase is architected & hardened for ~315M rows (partition pruning, --initial-load, tag:full_scan, ADLS Gen2). "
        "For local laptop/VM demonstrations, we run on bounded multi-month samples + live streaming ticks.",
        size=10,
        bold=True,
        color=C_BTC,
    )
    set_notes(
        s2,
        "خلينا نبدأ بالمشكلة الحقيقية اللي المشروع بيحلها. أي متداول أو محلل كمي محتاج يقارن حركة السعر دلوقتي بحركتها تاريخياً بنفس المقاييس. المشكلة إن الشموع الكبيرة زي الساعة واليوم بتخبي أحداث دقيقة جداً بتحصل جوه الثواني، زي الـ Flash Wicks والـ Volatility Spikes وتقلب ضغط الشراء والبيع.\n"
        "لما قررنا نبني المنصة على مستوى الثانية الواحدة — يعني بنتكلم في حوالي 315 مليون صف على مدار 10 سنين من 2017، بالإضافة لـ 86,400 شمعة جديدة كل يوم — قابلنا 4 تحديات هندسية حقيقية:\n"
        "1) عندنا مصدرين مختلفين تماماً: ملفات CSV تاريخية من غير Headers من Binance Vision، قصاد WebSocket JSON لايف بيبعت تحديثات قبل ما الثانية تقفل.\n"
        "2) Binance غيرت وحدة الوقت من Milliseconds في البيانات القديمة لـ Microseconds من أول 2025 وفي الـ WebSocket، فلو متوحدتش الداتا هتبوظ.\n"
        "3) أي تعارض أو تداخل بين الـ Batch والـ Streaming ممكن يعمل تكرار، وكمان استخدام DOUBLE بيضيع الدقة العشرية في الكريبتو.\n"
        "4) حساب الـ Rolling Windows زي الـ 14s RSI والـ 60s Volatility على ملايين الصفوف يا إما يضرب OOM لو اتجمع على Worker واحد، يا إما يتصفر غلط عند منتصف الليل.\n"
        "طبعاً للأمانة الهندسية: المعمارية متصممة للـ 315 مليون صف، وفي الـ Demo المحلي بنشغلها على عينة شهور محدودة مع البث المباشر عشان موارد الجهاز.",
    )

    # =========================================================================
    # SLIDE 3 — Section 2: Proposed Solution & Architecture (Gon)
    # =========================================================================
    s3 = prs.slides.add_slide(blank_layout)
    add_chrome(
        s3,
        3,
        total_slides,
        "02 · SOLUTION",
        "Proposed Solution & End-to-End Lakehouse Architecture",
        "Unified Lambda-to-Lakehouse design converging Speed & Batch paths into a single ACID Silver Delta table.",
        "Gon",
    )
    add_image_fitted(
        s3,
        ASSETS_DIR / "02_architecture_diagram.png",
        0.45,
        0.98,
        12.43,
        5.28,
        bg_card=C_LIGHT_CARD,
        border=C_CYAN,
        pad=0.06,
    )

    strips = [
        (
            "Bronze Layer",
            "Raw Binance Vision CSVs + Kafka 3.7 KRaft (24h buffer, 3 partitions).",
            C_BTC,
        ),
        (
            "Silver Delta Lake",
            "Unified stg_binance_klines_1s · UTC 1s · DECIMAL(18,8) · (year, month).",
            C_CYAN,
        ),
        (
            "Gold & Serving",
            "Trino 440 + dbt Kimball Star Schema + MetricFlow + Dual Power BI.",
            C_EMERALD,
        ),
    ]
    for idx, (t, d, col) in enumerate(strips):
        sx = 0.45 + idx * 4.18
        add_rect(s3, sx, 6.34, 4.02, 0.68, fill=C_CARD, line=col)
        add_textbox(s3, sx + 0.12, 6.38, 3.78, 0.24, t, size=11, bold=True, color=col)
        add_textbox(s3, sx + 0.12, 6.62, 3.78, 0.36, d, size=9, color=C_SUB)

    set_notes(
        s3,
        "الحل اللي صممناه في Bitcoinoo هو Medallion Lakehouse Architecture بتجمع بين مسارين (Lambda Architecture) بيتقابلوا في جدول Delta واحد:\n"
        "- فوق في مسار الـ Batch: Airflow بيسحب ملفات Binance Vision ويتأكد من الـ Checksum، وبعدها PySpark Batch بينضفها ويدمجها في طبقة الـ Silver.\n"
        "- تحت في مسار الـ Speed (Real-Time): WebSocket Producer بيسحب الشمعات المقفولة فقط ويحطها في Kafka KRaft، ومنه Spark Structured Streaming بيعمل MERGE كل 5 ثواني في نفس جدول الـ Silver.\n"
        "- الميزة الجوهرية إن التخزين مفصول وموحد — يعني نقدر نشغله Local على `./data` أو على Azure ADLS Gen2 (`abfss://`) بنفس الكود.\n"
        "- ومن طبقة الـ Silver، Trino 440 مع dbt وAstronomer Cosmos بيبنوا الـ Gold Star Schema والـ MetricFlow Semantic Layer، واللي بيتعرضوا في النهاية على Power BI.",
    )

    # =========================================================================
    # SLIDE 4 — Section 2: System Design & Why Delta Lakehouse (Gon)
    # =========================================================================
    s4 = prs.slides.add_slide(blank_layout)
    add_chrome(
        s4,
        4,
        total_slides,
        "02 · SYSTEM DESIGN",
        "System Design Flow & Why Delta Lakehouse",
        "Step-by-step data flow and architectural tradeoffs over PostgreSQL, DuckDB, and Plain Parquet.",
        "Gon",
    )
    add_image_fitted(
        s4,
        ASSETS_DIR / "03_system_design_diagram.png",
        0.45,
        0.98,
        6.05,
        6.04,
        bg_card=C_LIGHT_CARD,
        border=C_CYAN,
        pad=0.06,
    )

    add_card_header(
        s4,
        6.68,
        0.98,
        6.20,
        3.75,
        "Why Delta Lakehouse Instead of Alternatives?",
        accent=C_BTC,
        title_size=14,
    )
    add_styled_table(
        s4,
        6.82,
        1.48,
        5.92,
        3.10,
        ["Criterion", "PostgreSQL", "DuckDB", "Delta Lakehouse"],
        [
            [
                "315M Column Scans",
                "Slow (row-store, WAL)",
                "Fast (1-node)",
                "Fast (Parquet + pruning)",
            ],
            [
                "Batch + Stream Writers",
                "Row lock contention",
                "1-writer file lock",
                "ACID MERGE + retries",
            ],
            [
                "Zero-Copy Spark+Trino",
                "Coupled to 1 engine",
                "In-process file lock",
                "Yes (shared Delta files)",
            ],
            [
                "Cloud Scale-Out",
                "Vertical ceiling",
                "Single-node RAM",
                "ADLS Gen2 / S3 ready",
            ],
        ],
        [1.55, 1.35, 1.35, 1.67],
        font_size=9,
    )

    add_card_header(
        s4,
        6.68,
        4.86,
        6.20,
        2.16,
        "Key Architectural Contracts Enforced Across Layers",
        accent=C_EMERALD,
        title_size=13,
    )
    add_bullets(
        s4,
        6.84,
        5.32,
        5.88,
        1.62,
        [
            (
                "Single Candle Contract:",
                "1 closed candle per UTC second (is_candle_closed = TRUE, open_time primary key).",
            ),
            (
                "Zero-Copy Bridge:",
                "Spark writes Silver Delta; Trino reads directly via File Metastore + system.register_table.",
            ),
            (
                "Storage Portability:",
                "STORAGE_BACKEND=local|adls switches storage cleanly without rewriting SQL or Spark logic.",
            ),
        ],
        size=10,
        space_after=5,
        accent_color=C_EMERALD,
    )

    set_notes(
        s4,
        "على الشمال هنا الـ System Design الكامل خطوة بخطوة: من مصدرين Binance لحد طبقة الـ Serving، مع توضيح الـ Ports والـ Security.\n"
        "وعلى اليمين سؤال مهم دايماً بيتسأل: ليه اخترنا Delta Lakehouse ومستخدمناش PostgreSQL أو DuckDB؟\n"
        "- PostgreSQL ممتاز كـ OLTP، لكن مع 315 مليون صف وColumn Scans بيحصل Index/WAL bloat وبطء.\n"
        "- DuckDB أداة قوية جداً In-Process على جهاز واحد، لكن عندنا كاتبين في نفس الوقت (Spark Streaming كل 5 ثواني وSpark Batch يومياً بيعمل MERGE على نفس الجدول) وDuckDB بيشتغل بـ Single-Writer File Lock، غير إننا محتاجين Zero-Copy Sharing بين Spark وTrino.\n"
        "- Delta Lake جمع لنا سرعة الـ Columnar Parquet مع ACID Transactions، والـ Retry على التعارض، وجاهزية الـ Cloud على ADLS Gen2.\n"
        "ودلوقتي يوسف هياخدنا في تفاصيل الـ Bronze Batch Extraction إزاي بنجيب الداتا التاريخية بأمان ومن غير تكرار...",
    )

    # =========================================================================
    # SLIDE 5 — Section 3: Bronze Batch Extraction (Youssef)
    # =========================================================================
    s5 = prs.slides.add_slide(blank_layout)
    add_chrome(
        s5,
        5,
        total_slides,
        "03 · BRONZE BATCH",
        "Bronze Batch Extraction: List Generation, Deduplication & Hardening",
        "Airflow DAG download_binance_btcusdt_historical (04:00 UTC) + binance_historical_extract.py",
        "Youssef",
    )

    add_card_header(
        s5,
        0.45,
        1.00,
        6.10,
        4.72,
        "Smart List Generation (generate_file_list)",
        accent=C_CYAN,
        title_size=14,
    )
    add_bullets(
        s5,
        0.62,
        1.48,
        5.76,
        4.10,
        [
            (
                "Monthly + Daily Hybrid Strategy:",
                "Closed historical months pull consolidated Monthly ZIPs (avoids ~3,650+ tiny daily CSVs across 10 years); current month pulls Daily ZIPs.",
            ),
            (
                "10-Day Month-Boundary Grace Fallback:",
                "At start of a new month (MONTH_BOUNDARY_GRACE_DAYS = 10), checks monthly ZIP via HTTP HEAD; if 404 (not published yet), falls back to daily archives.",
            ),
            (
                "Parallel Dynamic Task Mapping:",
                "generate_file_list outputs pending archive descriptors -> expanded into download_archive tasks (max_active_tis_per_dag = 4).",
            ),
            (
                "Automatic Chaining:",
                "Triggers daily_btc_batch_and_dbt via TriggerDagRunOperator passing the exact bounded date range.",
            ),
            (
                "Optional Intraday REST Fill:",
                "fetch_intraday_klines_csv pulls today's closed candles via /api/v3/klines when include_intraday=True.",
            ),
        ],
        size=11,
        space_after=7,
        accent_color=C_CYAN,
    )

    add_card_header(
        s5,
        6.78,
        1.00,
        6.10,
        4.72,
        "Duplicate Handling & 5 Production Guards",
        accent=C_BTC,
        title_size=14,
    )
    add_bullets(
        s5,
        6.95,
        1.48,
        5.76,
        4.10,
        [
            (
                "Pre-Download Deduplication (_needs_processing):",
                "Skips archives whose non-empty CSV already exists locally or in ADLS (while include_existing=True lets Spark replay existing CSVs on retry).",
            ),
            (
                "Superseded Daily Cleanup:",
                "_cleanup_superseded_daily_csvs deletes daily CSVs (local & ADLS) the moment the consolidated monthly CSV lands — zero duplicate ingestion.",
            ),
            (
                "SHA-256 Checksum Gate:",
                "Fetches .CHECKSUM file and hashes ZIP in a single streaming pass (_download_verified_zip); mismatches wipe corrupt ZIPs.",
            ),
            (
                "Atomic .tmp Extraction & Security:",
                "_extract_verified_csv enforces HTTPS allowlist, path-traversal check, 20 GB zip-bomb cap, and atomic .tmp rename.",
            ),
            (
                "Accidental Backfill Clamp (resolve_run_range):",
                "Scheduled & default triggers clamp to [today - 2d, today - 1d] so clicking 'Run' never triggers a 10-year backfill.",
            ),
        ],
        size=11,
        space_after=7,
        accent_color=C_BTC,
    )

    add_rect(s5, 0.45, 5.86, 12.43, 1.12, fill=C_CARD_ALT, line=C_BORDER)
    add_textbox(
        s5,
        0.65,
        5.94,
        12.0,
        0.25,
        "ORCHESTRATION FLOW (airflow/dags/DAG-BTC.py)",
        size=10,
        bold=True,
        color=C_CYAN,
    )
    flow_steps = [
        "1. resolve_run_range\n(2-day safety clamp)",
        "2. generate_file_list\n(Monthly + HEAD fallback)",
        "3. download_archive[ ]\n(max 4 parallel, SHA-256)",
        "4. cleanup_dailies\n(remove superseded CSVs)",
        "5. TriggerDagRunOperator\n-> daily_btc_batch_and_dbt",
    ]
    for i, st in enumerate(flow_steps):
        fx = 0.65 + i * 2.44
        add_rect(s5, fx, 6.22, 2.28, 0.64, fill=C_CARD, line=C_CYAN)
        add_textbox(
            s5,
            fx + 0.06,
            6.26,
            2.16,
            0.56,
            st,
            size=9,
            bold=True,
            color=C_TEXT,
            align=PP_ALIGN.CENTER,
            valign=MSO_ANCHOR.MIDDLE,
        )

    set_notes(
        s5,
        "شكراً يا جون. في الـ Bronze Batch Extraction، الهدف كان إننا نسحب الداتا التاريخية واليومية من Binance Vision بشكل أوتوماتيك وآمن تماماً من غير ما نحمّل ملفات ناقصة أو نكرر داتا.\n"
        "أولاً في جزء الـ List Generation جوه `binance_historical_extract.py`: بدل ما ننزل ملف يومي لكل يوم على مدار 10 سنين (وده معناه أكتر من 3,650 ملف CSV صغير)، اعتمدنا على Hybrid Strategy: الشهور المقفولة بتسحب ملف شهري واحد، والشهر الحالي بيسحب ملفات يومية.\n"
        "وطبعاً في أول كام يوم من الشهر الجديد أوقات ملف الشهر اللي فات بيكون لسه منزلش؛ فعملنا 10-Day Grace Window بتعمل HTTP HEAD check — لو الملف الشهري لسه 404 بنسحب يومي مؤقتاً. وبعدين Airflow بيشغل Download Tasks بالتوازي بـ Dynamic Task Mapping (بحد أقصى 4 Tasks).\n"
        "ثانياً في معالجة التكرار والـ Hardening: دالة `_needs_processing` بتتأكد الأول هل الـ CSV موجود وسليم (سواء Local أو على ADLS) عشان متنزلوش تاني، وأول ما الملف الشهري ينزل، دالة `_cleanup_superseded_daily_csvs` بتمسح ملفات اليومي بتاعة الشهر ده عشان ما يتقروش مرتين.\n"
        "وكمان أأمنا التحميل بـ SHA-256 checksum verification، وفك الضغط في ملف `.tmp` الأول مع حماية من الـ Zip-bombs (بحد أقصى 20 GB) والـ Path Traversal، ودالة `resolve_run_range` اللي بتقفل التشغيل الافتراضي على آخر يومين بس عشان محدش يدوس Trigger بالخطأ ويسحب 10 سنين.\n"
        "وبمجرد ما الـ CSVs تنزل في Bronze، صبري هياخدنا إزاي شكلها وإزاي PySpark بينضفها...",
    )

    # =========================================================================
    # SLIDE 6 — Section 4: PySpark Batch — Bronze Data Dict (Sabry)
    # =========================================================================
    s6 = prs.slides.add_slide(blank_layout)
    add_chrome(
        s6,
        6,
        total_slides,
        "04 · PYSPARK BATCH",
        "PySpark Batch (1/2): Bronze Historical Data Dictionary",
        "Headerless 12-column schema (raw_binance_klines_historical) preserved as strings to prevent precision loss.",
        "Sabry",
    )

    add_styled_table(
        s6,
        0.45,
        1.00,
        8.35,
        5.95,
        ["#", "Column Name", "Bronze Type", "Business Definition & Cleaning Note"],
        [
            [
                "1",
                "open_time",
                "BIGINT",
                "Candle open epoch (13-digit ms pre-2025 OR 16-digit µs 2025+) -> UTC timestamp",
            ],
            [
                "2",
                "open_price",
                "VARCHAR",
                "First traded price in 1s window; kept as string before DECIMAL(18,8) cast",
            ],
            [
                "3",
                "high_price",
                "VARCHAR",
                "Highest traded price in 1s window (validated >= greatest(open, close))",
            ],
            [
                "4",
                "low_price",
                "VARCHAR",
                "Lowest traded price in 1s window (validated <= least(open, close))",
            ],
            ["5", "close_price", "VARCHAR", "Last traded price in 1s window"],
            ["6", "base_asset_volume", "VARCHAR", "Total BTC volume traded (>= 0)"],
            [
                "7",
                "close_time",
                "BIGINT",
                "Inclusive close epoch -> aligned to next-second UTC boundary (+1s)",
            ],
            ["8", "quote_asset_volume", "VARCHAR", "Total USDT volume traded (>= 0)"],
            [
                "9",
                "number_of_trades",
                "BIGINT",
                "Total individual trade executions in the 1-second candle",
            ],
            [
                "10",
                "taker_buy_base_volume",
                "VARCHAR",
                "Aggressive buy BTC volume (validated <= base_asset_volume)",
            ],
            [
                "11",
                "taker_buy_quote_volume",
                "VARCHAR",
                "Aggressive buy USDT volume (validated <= quote_asset_volume)",
            ],
            [
                "12",
                "ignore",
                "VARCHAR",
                "Legacy Binance API field kept for structural parity, dropped in Gold",
            ],
        ],
        [0.42, 2.05, 1.15, 4.73],
        font_size=9,
        mono_cols={1, 2},
    )

    add_card_header(
        s6,
        8.98,
        1.00,
        3.90,
        2.85,
        "Why Strings in Bronze?",
        accent=C_EMERALD,
        title_size=13,
    )
    add_bullets(
        s6,
        9.14,
        1.48,
        3.58,
        2.25,
        [
            (
                "No Float Drift:",
                "Reading raw CSV prices/volumes as StringType prevents IEEE-754 binary rounding errors before casting to DECIMAL(18,8).",
            ),
            (
                "Explicit RAW_CSV_SCHEMA:",
                "CSV files have NO header row; PySpark enforces the exact 12-field schema at read time instead of slow inferSchema.",
            ),
        ],
        size=10,
        space_after=8,
        accent_color=C_EMERALD,
    )

    add_card_header(
        s6, 8.98, 4.00, 3.90, 2.95, "The Mixed-Epoch Trap", accent=C_BTC, title_size=13
    )
    add_bullets(
        s6,
        9.14,
        4.48,
        3.58,
        2.35,
        [
            ("Pre-2025 Archives:", "13-digit milliseconds (e.g. 1704067200000)."),
            ("2025+ Archives:", "16-digit microseconds (e.g. 1792540815000000)."),
            (
                "Dynamic Spark Fix:",
                ">= 10^14 divides by 1,000,000; >= 10^11 divides by 1,000 -> uniform UTC seconds.",
            ),
        ],
        size=10,
        space_after=8,
        accent_color=C_BTC,
    )

    set_notes(
        s6,
        "شكراً يا يوسف. خلينا الأول نشوف شكل الداتا في طبقة الـ Bronze التاريخية (`raw_binance_klines_historical`) قبل ما PySpark يدخل عليها.\n"
        "الملفات اللي بتنزل من Binance Vision بتكون CSVs من غير Header خالص، ومكونة من 12 عمود. في الجدول قدامنا كل الأعمدة: `open_time` و`close_time` كـ BIGINT، والأسعار والأحجام (زي `open_price`, `high_price`, `low_price`, `close_price`, `base_asset_volume`, `quote_asset_volume`, وكميات الـ taker buy) كلها مقرية كـ `VARCHAR` / StringType في الأول.\n"
        "ليه سبنا الأسعار والأحجام Strings ومستخدمناش `DOUBLE` أو `inferSchema`؟ أولاً لأن `inferSchema` هيعمل Pass زيادة يبطّئ القراية على ملايين الصفوف، وثانياً عشان نحمي الدقة العشرية لحد 8 أرقام عشرية قبل ما نحولها لـ `DECIMAL(18,8)`.\n"
        "والفخ التاني في الـ Bronze هو الـ Epoch: الملفات القديمة قبل 2025 بتيجي بـ 13 رقم (Milliseconds)، والملفات الجديدة بـ 16 رقم (Microseconds)، وده اللي بنوحده ديناميكياً في خطوة التنضيف اللي هنشوفها في السلايد الجاية.",
    )

    # =========================================================================
    # SLIDE 7 — Section 4: PySpark Batch — Cleaning & Delta Writes (Sabry)
    # =========================================================================
    s7 = prs.slides.add_slide(blank_layout)
    add_chrome(
        s7,
        7,
        total_slides,
        "04 · PYSPARK BATCH",
        "PySpark Batch (2/2): Cleaning Pipeline, Dual-Path Delta Writes & Maintenance",
        "spark-jobs/batch_historical_ingest.py — Single-pass normalization, ACID MERGE, OPTIMIZE & weekly VACUUM.",
        "Sabry",
    )

    add_card_header(
        s7,
        0.45,
        1.00,
        6.10,
        4.78,
        "Cleaning & Normalization (transform_to_silver)",
        accent=C_EMERALD,
        title_size=14,
    )
    add_bullets(
        s7,
        0.62,
        1.48,
        5.76,
        4.18,
        [
            (
                "1. Timestamp Alignment:",
                "Normalizes ms (>= 10^11) and µs (>= 10^14) into UTC seconds; aligns close_time = close_time_sec + 1 (exclusive upper boundary).",
            ),
            (
                "2. Exact Financial Precision:",
                "Casts all 8 price & volume columns to DECIMAL(18, 8); sets is_candle_closed = TRUE and derives (year, month) partition columns.",
            ),
            (
                "3. OHLCV Sanity Validation:",
                "Filters out corrupt rows: prices > 0, high >= greatest(open, close), low <= least(open, close), volumes >= 0, taker_buy <= total_volume, close_time > open_time.",
            ),
            (
                "4. Single-Pass Deduplication & Sort:",
                "repartition('year', 'month') -> dropDuplicates(['open_time']) -> sortWithinPartitions('open_time') in ONE shuffle.",
            ),
            (
                "5. Pre-Write Schema Gate:",
                "validate_silver_schema verifies exact column names & Decimal types before any Delta write.",
            ),
        ],
        size=10.5,
        space_after=6,
        accent_color=C_EMERALD,
    )

    add_card_header(
        s7,
        6.78,
        1.00,
        6.10,
        4.78,
        "Dual-Path Writes & Delta Maintenance",
        accent=C_CYAN,
        title_size=14,
    )
    add_bullets(
        s7,
        6.95,
        1.48,
        5.76,
        4.18,
        [
            (
                "Path A — --initial-load (Bulk Append):",
                "Fast append into initialized empty Silver table (avoids 315M-row MERGE shuffle); dynamically scales shuffle partitions via resolve_shuffle_partitions.",
            ),
            (
                "Path B — Partition-Pruned Change-Only MERGE:",
                "Extracts touched (year, month) partitions, injects target.year/month predicates, and updates only changed rows using null-safe <=>.",
            ),
            (
                "Concurrency Retries (_execute_with_delta_retry):",
                "Exponential backoff handles simultaneous Batch + Streaming Delta commits cleanly.",
            ),
            (
                "Daily Partition-Scoped OPTIMIZE:",
                "Compacts only touched (year, month) partitions toward 128 MB Parquet files (DELTA_TARGET_FILE_SIZE_BYTES).",
            ),
            (
                "Weekly Sunday VACUUM (168h Retention):",
                "Protects active Trino/Spark readers from FileNotFoundException & keeps 7-day Time Travel rollback safety.",
            ),
        ],
        size=10.5,
        space_after=6,
        accent_color=C_CYAN,
    )

    add_rect(s7, 0.45, 5.92, 12.43, 1.05, fill=C_CARD_ALT, line=C_EMERALD)
    add_textbox(
        s7,
        0.65,
        5.99,
        12.0,
        0.24,
        "SILVER TRANSFORMATION PIPELINE (batch_historical_ingest.py)",
        size=10,
        bold=True,
        color=C_EMERALD,
    )
    pipe = [
        "12-Col Raw CSV\n(Strings + BIGINT)",
        "ms / µs -> UTC Sec\nclose_time + 1s",
        "DECIMAL(18, 8) Cast\n+ OHLCV Filters",
        "Single Shuffle\nRepartition+Dedup+Sort",
        "Silver Delta Table\n(year, month) + OPTIMIZE",
    ]
    for i, ptxt in enumerate(pipe):
        px = 0.65 + i * 2.44
        add_rect(s7, px, 6.26, 2.28, 0.60, fill=C_CARD, line=C_EMERALD)
        add_textbox(
            s7,
            px + 0.05,
            6.29,
            2.18,
            0.54,
            ptxt,
            size=9,
            bold=True,
            color=C_TEXT,
            align=PP_ALIGN.CENTER,
            valign=MSO_ANCHOR.MIDDLE,
        )

    set_notes(
        s7,
        "هنا في `batch_historical_ingest.py` بننفذ خطوة التنضيف والكتابة في Silver Delta Lake:\n"
        "أولاً في `transform_to_silver`: بنوحد الـ `open_time` و`close_time` من Milliseconds أو Microseconds لـ UTC timestamps، وبنزود ثانية على `close_time` عشان يتطابق مع نهاية الشمعة. بعدين بنحوّل الـ 8 أعمدة المالية لـ `DECIMAL(18,8)` ونطبق فلاتر منطقية زي إن `high` أكبر من أو يساوي `open` و`close`، وإن الـ `taker_buy` ميتخطاش الحجم الكلي.\n"
        "وللأداء، بنعمل `repartition` و`dropDuplicates(['open_time'])` و`sortWithinPartitions` في Shuffle واحد، وقبل أي كتابة، `validate_silver_schema` بيمنع أي Schema Drift.\n"
        "ثانياً فصلنا الكتابة لمسارين: في التحميل الأولي (`--initial-load`) بنعمل Bulk Append سريع على جدول فاضي بدل ما ندفع تكلفة MERGE على 315 مليون صف. أما التشغيل اليومي والـ Backfills فبيعمل **Partition-Pruned Change-Only MERGE** — بيستخرج الشهور اللي اتغيرت بس ويحطها في شرط الـ MERGE وميحدثش الصف إلا لو القيم اتغيرت فعلاً (`<=>`)، مع Retry loop لو حصل تعارض مع الـ Streaming.\n"
        "وأخيراً بعد كل باتش بنشغل `OPTIMIZE` على الـ Partitions المتأثرة عشان نوصل لحجم ملفات 128 MB، وبنشغل `VACUUM` أسبوعياً يوم الحد بـ Retention 168 ساعة (7 أيام) لحماية القراء وتوفير Time Travel.\n"
        "بكده خلصنا مسار الـ Batch Bronze لحد Silver. دلوقتي جون هياخدنا للمسار التاني: الـ Bronze WebSocket Producer وKafka.",
    )

    # =========================================================================
    # SLIDE 8 — Section 5: Bronze WebSocket Producer & Kafka (Gon)
    # =========================================================================
    s8 = prs.slides.add_slide(blank_layout)
    add_chrome(
        s8,
        8,
        total_slides,
        "05 · WS PRODUCER & KAFKA",
        "Bronze WebSocket Producer & Apache Kafka (KRaft)",
        "kafka-streaming/producer/main.py + Apache Kafka 3.7 KRaft (prod.binance.btc_usdt_1s.v1)",
        "Gon",
    )

    add_card_header(
        s8,
        0.45,
        1.00,
        3.95,
        4.78,
        "Why WebSockets > REST API?",
        accent=C_BTC,
        title_size=13,
    )
    add_bullets(
        s8,
        0.60,
        1.48,
        3.65,
        4.18,
        [
            (
                "No 1s Polling Overhead:",
                "REST polling every second wastes TLS/HTTP handshakes and risks IP rate-limit bans (HTTP 429/418).",
            ),
            (
                "Sub-Second Server Push:",
                "Single full-duplex wss://stream.binance.com:9443/stream?timeUnit=MICROSECOND socket pushes live ticks immediately.",
            ),
            (
                "Native Closed Signal:",
                "Stream includes boolean k.x flag — parse_kline_message drops partial ticks (k.x=False) & forwards finalized 1s candles only.",
            ),
            (
                "Future Multi-Symbol Ready:",
                "SYMBOLS env array subscribes cleanly to multiple pairs on one socket.",
            ),
        ],
        size=10.5,
        space_after=7,
        accent_color=C_BTC,
    )

    add_card_header(
        s8,
        4.58,
        1.00,
        4.25,
        4.78,
        "Tenacity Backoff & Error Handling",
        accent=C_CYAN,
        title_size=13,
    )
    add_bullets(
        s8,
        4.73,
        1.48,
        3.95,
        4.18,
        [
            (
                "24h Disconnect Survival:",
                "Binance drops WS connections every 24h & sends !serverShutdown; @retry uses wait_random_exponential(min=1, max=30) with jitter to avoid thundering-herd reconnects.",
            ),
            (
                "Auto Ping / Pong:",
                "websockets library handles Binance 20s heartbeat pings automatically.",
            ),
            (
                "Async Backpressure:",
                "On Kafka BufferError, _enqueue_with_backpressure polls producer & awaits asyncio.sleep(min(0.1*attempts, 1)) so the WS event loop never stalls.",
            ),
            (
                "Graceful SIGTERM Flush:",
                "Catches Docker stop signals, drains in-flight candle (5s timeout), & runs producer.flush(20s) inside 30s stop_grace_period.",
            ),
        ],
        size=10,
        space_after=6,
        accent_color=C_CYAN,
    )

    add_card_header(
        s8,
        9.01,
        1.00,
        3.87,
        4.78,
        "Kafka 3.7 KRaft & Guarantees",
        accent=C_VIOLET,
        title_size=13,
    )
    add_bullets(
        s8,
        9.16,
        1.48,
        3.57,
        4.18,
        [
            (
                "KRaft Mode (No ZooKeeper):",
                "Single controller+broker node cuts container overhead & failure surface.",
            ),
            (
                "Topic Contract:",
                "prod.binance.btc_usdt_1s.v1 created explicitly by kafka-init (auto_create_topics=false).",
            ),
            (
                "3 Partitions & Keying:",
                "Keyed by symbol (BTCUSDT) — preserves strict per-symbol ordering & leaves room to scale consumer parallelism.",
            ),
            (
                "24-Hour Retention:",
                "retention.ms = 86,400,000 (24h) buffers Spark restarts without disk bloat.",
            ),
            (
                "Idempotent Producer:",
                "enable.idempotence=True prevents duplicate broker writes on network retries; permanent errors fail-fast.",
            ),
        ],
        size=10,
        space_after=6,
        accent_color=C_VIOLET,
    )

    add_rect(s8, 0.45, 5.92, 12.43, 1.05, fill=C_CARD_ALT, line=C_BTC)
    add_textbox(
        s8,
        0.65,
        6.02,
        12.0,
        0.85,
        "Streaming Bronze Resilience Flow:   Binance Spot WS (microsecond)  -->  parse_kline_message (filter k.x == True)  -->  "
        "_enqueue_with_backpressure (BufferError async yield)  -->  Confluent Producer (enable.idempotence=True, retries)  -->  "
        "Kafka KRaft (3 partitions, 24h retention)  -->  SIGTERM Graceful Drain + flush()",
        size=11,
        bold=True,
        color=C_TEXT,
        valign=MSO_ANCHOR.MIDDLE,
    )

    set_notes(
        s8,
        "في مسار الـ Real-Time، أول خطوة هي سحب الداتا اللايف في الـ Bronze باستخدام Python Async WebSocket Producer وKafka.\n"
        "أول سؤال: ليه فضلنا WebSockets على الـ REST API؟ لأنك لو عملت Polling بالـ REST API كل ثانية هتفتح HTTP Connections كتير وهتاخد Rate-Limit Ban من Binance، غير التأخير. الـ WebSocket اتصال واحد مفتوح Full-Duplex بيبعتلنا الداتا لحظياً بالـ Microsecond، وفيه Flag اسمه `k.x` بيعرفنا هل الشمعة قفلت ولا لسه — فإحنا بنفلتر `k.x == True` بس.\n"
        "تاني نقطة هي الـ Error Handling: Binance بتفصل الاتصال إجباري كل 24 ساعة أو تبعت رسالة `!serverShutdown`. فاستخدمنا مكتبة `tenacity` بـ `wait_random_exponential(min=1, max=30)` عشان نرجع نتصل بـ Exponential Backoff عشوائي يمنع الضغط المفاجئ. ولو طابور Kafka اتملى (`BufferError`)، دالة `_enqueue_with_backpressure` بتعمل `poll(0)` وتسيب مساحة للـ `asyncio` loop عشان الـ WebSocket Ping/Pong ميفصلش. ووقت إيقاف الـ Container بـ `SIGTERM` بنعمل Graceful Flush خلال 30 ثانية عشان ولا شمعة تضيع.\n"
        "أخيراً بنبعت الشمعات لـ **Apache Kafka 3.7 بوضع KRaft** (من غير ZooKeeper). الـ Producer متفعل عليه `enable.idempotence=True` عشان الـ Retries متعملش Duplicates، والـ Topic اسمه `prod.binance.btc_usdt_1s.v1` متقسم **3 Partitions** بـ **Retention 24 ساعة** تحمي الداتا لو Spark وقف لأي سبب.\n"
        "ودلوقتي زياد هياخدنا لـ PySpark Structured Streaming إزاي بيقرا من Kafka ويكتب في Silver...",
    )

    # =========================================================================
    # SLIDE 9 — Section 6: PySpark Structured Streaming (Ziad)
    # =========================================================================
    s9 = prs.slides.add_slide(blank_layout)
    add_chrome(
        s9,
        9,
        total_slides,
        "06 · PYSPARK STREAMING",
        "PySpark Structured Streaming: Bronze Stream Dict & Scalable Ingestion",
        "spark-jobs/stream_bronze_to_silver.py — Unified contract, checkpointing, (year, month) partitioning & auto-compaction.",
        "Ziad",
    )

    add_card_header(
        s9,
        0.45,
        1.00,
        6.20,
        5.95,
        "Streaming Bronze Data Dict (raw_binance_klines_stream)",
        accent=C_AZURE,
        title_size=13,
    )
    add_styled_table(
        s9,
        0.60,
        1.48,
        5.90,
        5.32,
        ["Field", "Type", "Meaning & Silver Mapping"],
        [
            [
                "e / E",
                "VARCHAR / BIGINT",
                "Event type ('kline') & 16-digit µs event time",
            ],
            ["s", "VARCHAR", "Symbol ('BTCUSDT') — Kafka partition key"],
            ["k.t / k.T", "BIGINT", "Open & Close 16-digit µs epochs -> UTC 1s"],
            ["k.i", "VARCHAR", "Candle interval (always '1s')"],
            ["k.f / k.L", "BIGINT", "First & Last trade ID in the candle"],
            ["k.o/h/l/c", "VARCHAR", "OHLC prices as strings -> DECIMAL(18,8)"],
            ["k.v / k.q", "VARCHAR", "Base (BTC) & Quote (USDT) volumes"],
            ["k.n", "BIGINT", "Number of executed trades"],
            ["k.x", "BOOLEAN", "CRITICAL: Closed flag; filtered k.x == TRUE"],
            ["k.V / k.Q", "VARCHAR", "Taker buy BTC & USDT volumes"],
            ["k.B", "VARCHAR", "Legacy ignore field (dropped before Gold)"],
        ],
        [1.15, 1.45, 3.30],
        font_size=8.5,
        mono_cols={0, 1},
    )

    add_card_header(
        s9,
        6.83,
        1.00,
        6.05,
        5.95,
        "Why Spark Streaming > Basic Kafka Consumer Script?",
        accent=C_EMERALD,
        title_size=13,
    )
    add_bullets(
        s9,
        6.98,
        1.48,
        5.75,
        5.35,
        [
            (
                "1. Distributed Horizontal Scalability:",
                "A plain Python consumer hits single-process CPU/GIL limits on lag spikes or multi-symbol expansion; Spark distributes parsing & merges across worker cores (maxOffsetsPerTrigger=50,000).",
            ),
            (
                "2. Exactly-Once Checkpoint Recovery:",
                "Persists Kafka offsets & state in CHECKPOINT_DIR (local or abfss://) — crashes resume from exact offset without loss.",
            ),
            (
                "3. Same Cleaning Contract (normalize_to_silver):",
                "Reuses the exact ms/µs alignment, DECIMAL(18,8) casting, and OHLCV validation as Batch — zero logic skew.",
            ),
            (
                "4. (year, month) Partitioning + Pruned MERGE:",
                "foreachBatch (5s trigger) deduplicates and injects explicit (year, month) predicates so Delta MERGE never scans historical years; 5 conflict retries protect against Batch overlap.",
            ),
            (
                "5. Self-Healing Small-File Compaction:",
                "Runs OPTIMIZE on touched partitions every COMPACT_EVERY_N_BATCHES = 20 micro-batches, feeding streaming_btc_incremental_and_dbt (* * * * *).",
            ),
        ],
        size=10.5,
        space_after=8,
        accent_color=C_EMERALD,
    )

    set_notes(
        s9,
        "شكراً يا جون. دلوقتي نشوف الطرف التاني اللي بيسحب من Kafka في الـ Speed Layer وهو `spark-jobs/stream_bronze_to_silver.py`.\n"
        "على الشمال عندنا الـ **Streaming Bronze Data Dictionary** (`raw_binance_klines_stream`): الداتا بتوصل من Kafka كـ JSON Nested جوه Object اسمه `k`؛ أهمهم `k.t` و`k.T` بالـ Microseconds، والأسعار والأحجام `k.o, k.h, k.l, k.c, k.v, k.q`، وطبعاً `k.x` اللي بنفلتر عليه تاني للتأكيد (`k.x == True`).\n"
        "طب ليه استخدمنا **PySpark Structured Streaming** ومش مجرد Python Kafka Consumer عادي؟\n"
        "1) الـ Consumer العادي محكوم بـ Process واحدة وPython GIL؛ لو حصل Backlog أو زودنا عملات في `SYMBOLS` هيتخنق. Spark بيتوزع أفقياً على الـ Workers وبيتحكم في الـ Backpressure بـ `maxOffsetsPerTrigger = 50,000`.\n"
        "2) Spark بيدينا Fault-Tolerant **Checkpointing**، فلو حصل Restart بيكمل من آخر Offset بالظبط.\n"
        "3) بنطبق نفس دالة `normalize_to_silver` والـ `DECIMAL(18,8)` اللي في الـ Batch عشان نضمن توحيد البيانات، وبنعمل `foreachBatch` ACID MERGE كل **5 ثواني** مع 5 محاولات Retry لو حصل تصادم مع الـ Batch.\n"
        "4) التقسيم بـ **`(year, month)`** بيخلّي الـ MERGE يلمس الشهر الحالي بس من غير ما يفتح الـ 10 سنين، وكل **20 Micro-Batch** بيشغل `OPTIMIZE` أوتوماتيك عشان يمنع تراكم الملفات الصغيرة. وبعدها DAG الـ Streaming بتشغل dbt كل دقيقة تودي الداتا للـ Gold.\n"
        "ودلوقتي أحمد هياخدنا لطبقة الـ Gold والـ Star Schema والـ Orchestration...",
    )

    # =========================================================================
    # SLIDE 10 — Section 7: The Gold Layer (1/2) Star Schema & Metrics (Ahmed)
    # =========================================================================
    s10 = prs.slides.add_slide(blank_layout)
    add_chrome(
        s10,
        10,
        total_slides,
        "07 · GOLD LAYER",
        "The Gold Layer (1/2): Kimball Star Schema & Quantitative Metrics",
        "Zero-copy Trino 440 + File Metastore -> dbt Core incremental Star Schema partitioned monthly by year_month.",
        "Ahmed",
    )

    add_image_fitted(
        s10,
        ASSETS_DIR / "01_star_schema.png",
        0.45,
        0.98,
        6.75,
        4.95,
        bg_card=C_CARD_ALT,
        border=C_VIOLET,
        pad=0.06,
    )

    add_card_header(
        s10,
        7.38,
        0.98,
        5.50,
        2.95,
        "Kimball Star Schema & Common Metrics",
        accent=C_VIOLET,
        title_size=13,
    )
    add_bullets(
        s10,
        7.53,
        1.44,
        5.20,
        2.40,
        [
            (
                "fct_btc_klines_1s (1s Grain, year_month part):",
                "OHLCV + taker buy/sell base & quote volumes + quantitative indicators: log_return, candle_spread, avg_trade_size, buy_sell_imbalance, rsi_14_sec, realized_volatility_60s.",
            ),
            (
                "Role-Playing dim_date & dim_time:",
                "Joined twice (date_utc_key/date_eg_key & time_utc_key/time_eg_key) for dual UTC & Africa/Cairo analysis with zero duplication.",
            ),
            (
                "Junk Dim (dim_market_regime):",
                "Pre-computes 5x5x4x3x2x2 = 1,200 regime combinations (RSI, Imbalance, Volatility, Spread, Spike, Extreme Wick) into 1 compact integer key.",
            ),
        ],
        size=10,
        space_after=5,
        accent_color=C_VIOLET,
    )

    add_card_header(
        s10,
        7.38,
        4.04,
        5.50,
        1.89,
        "Solving Window OOMs & Midnight Reset",
        accent=C_CYAN,
        title_size=13,
    )
    add_bullets(
        s10,
        7.53,
        4.48,
        5.20,
        1.38,
        [
            (
                "360-Row Day-Boundary Carry-Over:",
                "Injects trailing 360s of Day D into Day D+1 (is_output_row=FALSE) so parallel day windows compute exact 14s RSI, 60s Vol & 300s MA with zero midnight reset.",
            ),
            (
                "700s Incremental Lookback:",
                "Reads max_open_time - 700s (360s warm-up + 300s rewrite) with Silver pruning.",
            ),
        ],
        size=10,
        space_after=5,
        accent_color=C_CYAN,
    )

    add_rect(s10, 0.45, 6.04, 12.43, 0.94, fill=C_CARD_ALT, line=C_VIOLET)
    add_textbox(
        s10,
        0.65,
        6.12,
        12.0,
        0.78,
        "Zero-Copy Bridge (register_trino_silver.py):  Trino 440 uses delta_lake connector with hive.metastore=file & delta.register-table-procedure.enabled=true. "
        "An idempotent Airflow task checks SHOW TABLES and calls delta.system.register_table — querying Spark's Silver Delta files directly without a heavy Hive Metastore JVM or data copies.",
        size=10,
        bold=True,
        color=C_TEXT,
        valign=MSO_ANCHOR.MIDDLE,
    )

    set_notes(
        s10,
        "شكراً يا زياد. في طبقة الـ Gold، صممنا البيانات على **Kimball Star Schema** في `dbt-transformations` فوق Trino 440.\n"
        "عندنا في النص الـ Fact Table `fct_btc_klines_1s` على مستوى الثانية الواحدة ومقسمة شهرياً بـ `year_month`، وفيها كل الـ Common Metrics المحسوبة جاهزة: OHLCV، وكميات الشراء والبيع للميكرز والتيكرز، ومعاها مؤشرات كمية زي `log_return`، `candle_spread`، `avg_trade_size`، `buy_sell_imbalance`، `rsi_14_sec`، و`realized_volatility_60s`.\n"
        "وحولها 3 Dimensions رئيسية:\n"
        "1) `dim_date` و`dim_time` كـ **Role-Playing Dimensions**: مربوطين مرتين (`utc` و`eg`) عشان التحليل بتوقيت UTC وتوقيت القاهرة من غير تكرار.\n"
        "2) **`dim_market_regime` (Junk Dimension)**: بدل ما نكرر 6 أعمدة تصنيفات في 315 مليون صف، جمعنا كل الـ 1,200 احتمال (`5×5×4×3×2×2` لـ RSI وImbalance وVolatility وSpread وFlags) في Integer Key واحد!\n"
        "وأكبر تحدي حليناه في `fct_btc_klines_1s.sql`: عشان نحسب الـ Rolling Windows (14s, 60s, 300s) من غير OOM، قسمنا الحسابات باليوم، وحقنا آخر **360 صف** من كل يوم في بداية اليوم اللي بعده (`is_output_row = FALSE`) كـ Warm-up context عشان الحسابات متتصفرش عند منتصف الليل! وفي التشغيل الـ Incremental بنرجع 700 ثانية Lookback.\n"
        "وربطنا Spark بـ Trino عن طريق File Metastore و`delta.system.register_table` في Task مستقلة من غير Hive Metastore Server تقيل ومن غير نسخ للداتا.",
    )

    # =========================================================================
    # SLIDE 11 — Section 7: The Gold Layer (2/2) Testing, DAG Options, Cosmos (Ahmed)
    # =========================================================================
    s11 = prs.slides.add_slide(blank_layout)
    add_chrome(
        s11,
        11,
        total_slides,
        "07 · GOLD OPS & COSMOS",
        "The Gold Layer (2/2): Testing, full_scan, daily_dag Options, Cosmos & Backfill",
        "Granular Astronomer Cosmos orchestration, tiered dbt quality gates, and safe operational controls.",
        "Ahmed",
    )

    cosmos_img = SCREENSHOTS_DIR / "airflow_cosmos_dag.jpg"
    add_image_fitted(
        s11,
        cosmos_img,
        0.45,
        0.98,
        6.20,
        3.65,
        bg_card=C_LIGHT_CARD,
        border=C_VIOLET,
        pad=0.05,
    )

    add_card_header(
        s11,
        0.45,
        4.74,
        6.20,
        2.24,
        "Astronomer Cosmos (DbtTaskGroup)",
        accent=C_VIOLET,
        title_size=13,
    )
    add_bullets(
        s11,
        0.60,
        5.18,
        5.90,
        1.72,
        [
            (
                "Native Airflow Graph:",
                "Renders every dbt model & test (dim_date, dim_time, dim_market_regime, stg_binance_klines_1s, fct_btc_klines_1s) as individual Airflow tasks.",
            ),
            (
                "Granular Retries & Lineage:",
                "Replaces opaque BashOperator runs — failed models retry independently without re-running upstream stages (TestBehavior.AFTER_ALL).",
            ),
        ],
        size=10,
        space_after=5,
        accent_color=C_VIOLET,
    )

    add_card_header(
        s11,
        6.83,
        0.98,
        6.05,
        2.22,
        "Tiered Data Testing & tag:full_scan Option",
        accent=C_EMERALD,
        title_size=13,
    )
    add_bullets(
        s11,
        6.98,
        1.42,
        5.75,
        1.70,
        [
            (
                "Routine Fast Checks (Every Run):",
                "not_null assertions on keys/metrics + custom SQL tests: assert_positive_prices & assert_high_greater_than_low.",
            ),
            (
                "Gated Heavy Checks (tag:full_scan):",
                "unique(fact_key) & relationships(dim_*) scan 315M rows -> excluded daily via --exclude tag:full_scan; enabled via DBT_RUN_FULL_SCAN_TESTS=true or make dbt-test-full.",
            ),
            (
                "Post-Run Freshness Gate:",
                "validate_gold_metrics asserts MAX(fact_key) is populated in Trino.",
            ),
        ],
        size=9.5,
        space_after=4,
        accent_color=C_EMERALD,
    )

    add_card_header(
        s11,
        6.83,
        3.30,
        6.05,
        2.38,
        "daily_btc_batch_and_dbt — 5 DAG Param Options",
        accent=C_BTC,
        title_size=13,
    )
    add_styled_table(
        s11,
        6.98,
        3.74,
        5.75,
        1.82,
        ["DAG Param", "Default", "Operational Purpose"],
        [
            [
                "start_date / end_date",
                "2017-08-17 / null",
                "Bounded range (clamped to 2d unless set)",
            ],
            ["initial_load", "False", "One-time bulk append into empty Silver"],
            ["include_intraday", "False", "Also fetch today's closed REST candles"],
            ["run_vacuum", "False", "Force VACUUM (else weekly Sunday UTC)"],
        ],
        [1.55, 1.35, 2.85],
        font_size=8.5,
        mono_cols={0, 1},
    )

    add_card_header(
        s11,
        6.83,
        5.78,
        6.05,
        1.20,
        "Safe Backfill Workflow",
        accent=C_CYAN,
        title_size=12,
    )
    add_textbox(
        s11,
        6.98,
        6.18,
        5.75,
        0.72,
        'Pass explicit JSON conf (e.g. {"start_date":"2026-10-01","end_date":"2026-10-15"}) to replay/backfill any range safely: '
        "include_existing=True re-ingests CSVs, Spark runs partition-pruned MERGE, and dbt incremental rebuilds only affected windows.",
        size=9.5,
        color=C_SUB,
    )

    set_notes(
        s11,
        "في السلايد دي بنشوف إزاي بندير طبقة الـ Gold والاختبارات في Airflow:\n"
        "أولاً **Astronomer Cosmos (`DbtTaskGroup`)**: زي ما باين في السكرين شوت على الشمال، بدل ما نشغل dbt كـ Bash command واحد أعمى، Cosmos فكّ كل Model وكل Test لـ Airflow Task مستقلة بالـ Dependencies بتاعتها، فبنقدر نعمل Retry على مستوى الـ Model الواحد ونشوف الـ Lineage لايف.\n"
        "ثانياً **الـ Testing وخاصية الـ `full_scan`**: عندنا اختبارات سريعة بتشتغل في كل تشغيل يومي زي `not_null` واختبارات الأسعار (`assert_positive_prices`, `assert_high_greater_than_low`)، وفحص الـ Freshness بتاع `MAX(fact_key)` في Trino. أما الاختبارات التقيلة اللي بتعمل Full Table Scan على 315 مليون صف زي `unique` و`relationships` فحطينالها Tag اسمه **`tag:full_scan`**؛ بنستبعدها في التشغيل اليومي ونشغلها بـ `DBT_RUN_FULL_SCAN_TESTS=true` أو `make dbt-test-full`.\n"
        "ثالثاً الـ **DAG Options في `daily_btc_batch_and_dbt`**: عندنا 5 Parameters نقدر نتحكم بيهم من واجهة Airflow: `start_date`, `end_date`, `initial_load` (للتحميل الأولي السريع), `include_intraday` (لسحب شمعات النهاردة من REST API), و`run_vacuum` (لتشغيل الـ Vacuum يدوياً بدل يوم الحد).\n"
        "وبكده الـ **Backfill** آمن تماماً: ندي التاريخ المطلوب، الـ DAG تسحب أو تعيد قراية CSVs، Spark يعمل Partition-Pruned MERGE، وdbt يحدث الـ Gold تلقائياً.",
    )

    # =========================================================================
    # SLIDE 12 — Section 8: The Semantic Layer (Ahmed)
    # =========================================================================
    s12 = prs.slides.add_slide(blank_layout)
    add_chrome(
        s12,
        12,
        total_slides,
        "08 · SEMANTIC LAYER",
        "The Semantic Layer: dbt Metrics & MetricFlow for BI Users",
        "Governed metric definitions in metrics.yml & semantic_models.yml eliminating KPI drift across dashboards & SQL.",
        "Ahmed",
    )

    add_rect(s12, 0.45, 0.98, 12.43, 0.78, fill=C_CARD_ALT, line=C_VIOLET)
    add_textbox(
        s12,
        0.65,
        1.05,
        12.0,
        0.64,
        "Why a Semantic Layer? Without governed metrics, analysts rewrite 'Order Flow Imbalance' or 'Net Taker Volume' differently in SQL, Python, and Power BI DAX. "
        "dbt MetricFlow centralizes entities, time spines, and formulas once in version-controlled YAML.",
        size=11,
        bold=True,
        color=C_TEXT,
        valign=MSO_ANCHOR.MIDDLE,
    )

    add_card_header(
        s12,
        0.45,
        1.90,
        5.20,
        5.08,
        "6 Semantic Models + Time Spine",
        accent=C_CYAN,
        title_size=14,
    )
    add_styled_table(
        s12,
        0.60,
        2.38,
        4.90,
        4.42,
        ["Semantic Model", "Grain / Role", "Key Entities & Dimensions"],
        [
            [
                "btc_klines_1s",
                "Fact (1s candle)",
                "PK candle; FKs date/time UTC & EG, market_regime; 13 measures",
            ],
            [
                "dim_date",
                "UTC Calendar",
                "date_utc PK; day_of_week, month_name, quarter, year, is_weekend",
            ],
            [
                "dim_date_cairo",
                "Cairo Role-Play",
                "date_eg PK; cairo_calendar_date, cairo_quarter, cairo_is_weekend",
            ],
            [
                "dim_time",
                "UTC Second",
                "time_utc PK; time_of_day, hour, minute, second",
            ],
            [
                "dim_time_cairo",
                "Cairo Role-Play",
                "time_eg PK; cairo_time_of_day, cairo_hour_of_day",
            ],
            [
                "dim_market_regime",
                "1,200 States",
                "rsi_regime, imbalance_regime, volatility_regime, flags",
            ],
            [
                "metricflow_time_spine",
                "Daily Spine",
                "Continuous calendar date_day for MetricFlow <= 1.8",
            ],
        ],
        [1.50, 1.15, 2.25],
        font_size=8.5,
        mono_cols={0},
    )

    add_card_header(
        s12,
        5.83,
        1.90,
        7.05,
        5.08,
        "16 Governed dbt Metrics (metrics.yml)",
        accent=C_EMERALD,
        title_size=14,
    )
    add_textbox(
        s12,
        5.98,
        2.36,
        6.75,
        0.26,
        "12 SIMPLE METRICS (Single-Measure Aggregations)",
        size=10,
        bold=True,
        color=C_BTC,
    )
    add_bullets(
        s12,
        5.98,
        2.64,
        6.75,
        2.15,
        [
            (
                "Volume & Activity:",
                "bitcoin_trading_volume_usd, bitcoin_trading_volume_btc, total_trades_count",
            ),
            (
                "Momentum & Volatility:",
                "average_market_rsi (14s), average_realized_volatility (60s), average_candle_spread",
            ),
            ("Price Extremes:", "period_max_high_price, period_min_low_price"),
            (
                "Taker Order Flow:",
                "taker_buy_volume_btc, taker_sell_volume_btc, taker_buy_volume_usd, taker_sell_volume_usd",
            ),
        ],
        size=10,
        space_after=5,
        accent_color=C_BTC,
    )

    add_rect(s12, 5.98, 4.80, 6.75, 0.015, fill=C_BORDER, line=None, rounded=False)
    add_textbox(
        s12,
        5.98,
        4.90,
        6.75,
        0.26,
        "4 DERIVED METRICS (Cross-Measure Business Formulas)",
        size=10,
        bold=True,
        color=C_EMERALD,
    )
    add_styled_table(
        s12,
        5.98,
        5.20,
        6.75,
        1.64,
        ["Derived Metric Name", "Governed Formula"],
        [
            [
                "net_taker_volume_flow_btc",
                "taker_buy_volume_btc - taker_sell_volume_btc",
            ],
            [
                "net_taker_volume_flow_usd",
                "taker_buy_volume_usd - taker_sell_volume_usd",
            ],
            ["period_price_range", "period_max_high_price - period_min_low_price"],
            [
                "average_order_imbalance",
                "net_taker_volume_flow_btc / NULLIF(bitcoin_trading_volume_btc, 0)",
            ],
        ],
        [2.35, 4.40],
        font_size=8.5,
        mono_cols={0, 1},
    )

    set_notes(
        s12,
        "عشان نساعد مستخدمي الـ BI ونضمن إن مفيش اختلاف في حساب الـ KPIs بين SQL وPower BI وأي Notebook، بنينا **Semantic Layer** كاملة باستخدام **dbt MetricFlow**.\n"
        "على الشمال عرفنا **6 Semantic Models** في `semantic_models.yml` بتغطي الـ Fact table والـ Role-Playing Dimensions بتوع التوقيتين (UTC وCairo) و`dim_market_regime`، ومعاهم `metricflow_time_spine` كـ Daily time spine.\n"
        "وعلى اليمين عرفنا **16 Metric موحدين** في `metrics.yml`: 12 Simple Metrics زي أحجام التداول بالـ BTC والـ USDT، عدد الصفقات، متوسط الـ RSI، متوسط الـ Volatility، وأحجام الـ Taker Buy وSell؛ و4 Derived Metrics بتحسب المعادلات المشتقة زي `net_taker_volume_flow_btc` و`period_price_range` و`average_order_imbalance`.\n"
        "النتيجة إن أي مستخدم BI أو أداة تحليلية بتسحب نفس التعريف المعتمد والموثق من مكان واحد.\n"
        "ودلوقتي زياد هياخدنا لطبقة الـ Power BI Dashboard والتحدي اللي واجهناه مع Azure Cloud BI...",
    )

    # =========================================================================
    # SLIDE 13 — Section 9: Power BI Dashboard & Azure BI Hurdle (Ziad)
    # =========================================================================
    s13 = prs.slides.add_slide(blank_layout)
    add_chrome(
        s13,
        13,
        total_slides,
        "09 · POWER BI & HURDLE",
        "Power BI Dashboard & Solving the Azure Cloud BI Hurdle",
        "15 custom DAX measures in dashboard/BTC.pbix + pragmatic dual-version local architecture for Localhost & Azure.",
        "Ziad",
    )

    add_image_fitted(
        s13,
        DOCS_DIR / "power-bi-overview.png",
        0.45,
        0.98,
        7.65,
        4.70,
        bg_card=C_LIGHT_CARD,
        border=C_BTC,
        pad=0.06,
    )

    add_rect(s13, 0.45, 5.80, 7.65, 1.18, fill=C_CARD, line=C_BORDER)
    add_textbox(
        s13,
        0.60,
        5.86,
        7.35,
        0.24,
        "15 CUSTOM DAX MEASURES ON STAR SCHEMA (BTC.pbix / BTC.pbit)",
        size=10,
        bold=True,
        color=C_BTC,
    )
    add_bullets(
        s13,
        0.60,
        6.12,
        7.35,
        0.80,
        [
            (
                "Price & Momentum:",
                "Opening Price, Closing Price, Price Change %, Price Change Color, Average RSI, RSI Status, Average Volatility.",
            ),
            (
                "Volume & Order Flow:",
                "Total Volume, Total Trading Value, Total Trades, Buy/Sell Volume, Buy Pressure %, Avg Trade Size.",
            ),
        ],
        size=9.5,
        space_after=3,
        accent_color=C_BTC,
    )

    add_card_header(
        s13,
        8.28,
        0.98,
        4.60,
        2.88,
        "The Azure Cloud BI Hurdle",
        accent=C_ROSE,
        title_size=13,
    )
    add_bullets(
        s13,
        8.43,
        1.44,
        4.30,
        2.34,
        [
            (
                "No Native Trino / Delta Connector:",
                "Power BI Service (cloud web) cannot natively connect or schedule refreshes against a custom VM-hosted Trino + Delta Lake endpoint without paid On-Premises Data Gateway / Pro licensing.",
            ),
            (
                "Direct Cloud Lake Constraints:",
                "Serving raw partitioned Delta logs directly to Power BI Service adds authentication & gateway bottlenecks under student/demo Azure accounts.",
            ),
        ],
        size=10,
        space_after=6,
        accent_color=C_ROSE,
    )

    add_card_header(
        s13,
        8.28,
        4.00,
        4.60,
        2.98,
        "Our Solution: 2 Local Power BI Versions",
        accent=C_EMERALD,
        title_size=13,
    )
    add_bullets(
        s13,
        8.43,
        4.46,
        4.30,
        2.44,
        [
            (
                "Version 1 — Localhost Edition:",
                "Points directly to local Docker Trino (localhost:8082 / delta.gold.*) for offline development, fast iteration, and local data-sample demos.",
            ),
            (
                "Version 2 — Azure Cloud Edition:",
                "Points directly to our Azure Cloud Storage / Azure VM Gold layer so analysts explore real cloud-persisted data from Power BI Desktop with full Star Schema & DAX interactivity.",
            ),
        ],
        size=10,
        space_after=7,
        accent_color=C_EMERALD,
    )

    set_notes(
        s13,
        "شكراً يا أحمد. في طبقة العرض النهائية، بنينا الـ Power BI Dashboard في `dashboard/BTC.pbix` فوق نفس الـ Star Schema بالظبط (`factTable`, `dimDate`, `dimTime`, `dimMarketRegime`) ومعاها **15 Custom DAX Measure** بتغطي السعر، تغير السعر، الـ RSI، الـ Volatility، وتدفق السيولة زي `Buy Pressure %`.\n"
        "بس هنا واجهتنا مشكلة عملية مهمة مع **Azure Cloud BI**: Power BI Service (النسخة السحابية على الويب) مبيقدرش يتصل مباشرة بـ Trino + Delta Lake على VM خاصة من غير On-Premises Data Gateway وترخيص Pro/Fabric، وكمان ربط الـ Cloud Service بـ Delta Lake مباشرة كان عائق في الحسابات الطلابية.\n"
        "فحلينا الموضوع بذكاء عملي: عملنا **نسختين Local من Power BI Desktop**:\n"
        "1) **نسخة Localhost**: مربوطة بـ Trino المحلي (`localhost:8082`) عشان نشتغل بيها Offline وفي Demo العينة المحلية.\n"
        "2) **نسخة Azure Cloud**: مربوطة مباشرة بـ Azure Cloud Storage / الـ VM بتاعتنا، فبنفتحها محلياً ونستعرض داتا الـ Cloud الحية بكل الـ Slicers والـ Visuals من غير Gateway.\n"
        "ودلوقتي أحمد هيكلمنا عن رحلة الـ Cloud Migration على Azure والـ VM اللي استقرينا عليها...",
    )

    # =========================================================================
    # SLIDE 14 — Section 9.5: Cloud Migration & Azure VM Specs (Ahmed)
    # =========================================================================
    s14 = prs.slides.add_slide(blank_layout)
    add_chrome(
        s14,
        14,
        total_slides,
        "09.5 · CLOUD MIGRATION",
        "Cloud Migration to Azure: ADLS Gen2, Hurdles & Final VM Specs",
        "Seamless STORAGE_BACKEND=adls switch (docs/azure_deployment_guide.md) + production Ubuntu VM sizing.",
        "Ahmed",
    )

    add_rect(s14, 0.45, 0.98, 12.43, 0.86, fill=C_CARD_ALT, line=C_AZURE)
    add_textbox(
        s14,
        0.62,
        1.04,
        12.1,
        0.25,
        "UNIFIED ADLS GEN2 MEDALLION LAYOUT (STORAGE_BACKEND=adls -> abfss://<container>@<account>.dfs.core.windows.net/)",
        size=10,
        bold=True,
        color=C_AZURE,
    )
    add_textbox(
        s14,
        0.62,
        1.32,
        12.1,
        0.44,
        "bronze/historical/   |   silver/stg_binance_klines_1s/   |   gold/ (Star Schema)   |   checkpoints/streaming_silver_merge/   |   metastore/ (Trino File HMS)   [Verified via make verify-adls]",
        size=10,
        font=FONT_MONO,
        color=C_TEXT,
    )

    add_card_header(
        s14,
        0.45,
        1.98,
        6.05,
        5.00,
        "Cloud Migration Hurdles We Overcame",
        accent=C_ROSE,
        title_size=14,
    )
    add_bullets(
        s14,
        0.62,
        2.46,
        5.72,
        4.40,
        [
            (
                "1. Hierarchical Namespace (HNS) Requirement:",
                "Standard Azure Blob Storage fails on abfss:// writes ('HNS not enabled'). Had to provision ADLS Gen2 with --enable-hierarchical-namespace true.",
            ),
            (
                "2. Multi-Engine Cloud Auth Wiring:",
                "Spark needed hadoop-azure:3.3.4 + Shared Key / OAuth configs (storage_config.py); Trino needed dynamic delta.properties env injection (trino/entrypoint.sh); Airflow needed adls_storage.py.",
            ),
            (
                "3. VM Networking & Security Hardening:",
                "Configuring Azure NSG inbound rules (ports 8085, 8082, 8081) safely via IP allowlists & SSH port-forwarding tunnels (ssh -L), plus regenerating Fernet/Postgres secrets.",
            ),
            (
                "4. Container RAM Contention on Cloud VM:",
                "Running 10+ Docker services (Spark + Trino + Airflow + Kafka + Postgres) together triggered OOMs on small VMs — solved by sizing to 16 GB RAM & tuning SPARK_WORKER_MEMORY.",
            ),
        ],
        size=10.5,
        space_after=8,
        accent_color=C_ROSE,
    )

    add_card_header(
        s14,
        6.68,
        1.98,
        6.20,
        5.00,
        "Final Azure VM & Per-Service Resource Budget",
        accent=C_AZURE,
        title_size=14,
    )
    add_rect(s14, 6.84, 2.46, 5.88, 0.88, fill=C_CARD_ALT, line=C_AZURE)
    add_textbox(
        s14,
        6.98,
        2.52,
        5.60,
        0.30,
        "Azure VM SKU: Standard_D4s_v5  (Ubuntu 22.04 / 24.04 LTS)",
        size=13,
        bold=True,
        color=C_AZURE,
    )
    add_textbox(
        s14,
        6.98,
        2.84,
        5.60,
        0.42,
        "4 vCPUs  ·  16 GB RAM  ·  128 GB Premium SSD  ·  Same region as ADLS Gen2\n(Scale-up path for full 315M backfill: Standard_D8s_v5 — 8 vCPU / 32 GB RAM)",
        size=9.5,
        color=C_SUB,
    )

    add_styled_table(
        s14,
        6.84,
        3.48,
        5.88,
        2.75,
        ["Service / Container", "RAM Budget", "Tuning / Notes"],
        [
            ["Spark Worker + Driver", "4 – 6 GB", "SPARK_WORKER_MEMORY=4G, CORES=2"],
            [
                "Trino Coordinator/Worker",
                "2 – 4 GB",
                "trinodb/trino:440 (zero-copy Delta)",
            ],
            ["Airflow + Postgres 13", "2 – 3 GB", "LocalExecutor + metadata DB"],
            [
                "Kafka KRaft + WS Producer",
                "1 – 1.5 GB",
                "24h retention keeps cache small",
            ],
            ["Ubuntu OS + Docker Overhead", "~1.5 GB", "Headroom for spikes & merges"],
        ],
        [2.10, 1.15, 2.63],
        font_size=9,
    )

    add_textbox(
        s14,
        6.84,
        6.32,
        5.88,
        0.56,
        "Smoke-tested end-to-end with `make verify-adls` (writes, reads & verifies DECIMAL(18,8) Delta table on abfss://).",
        size=9.5,
        bold=True,
        color=C_EMERALD,
    )

    set_notes(
        s14,
        "هنا بنستعرض رحلة الـ Cloud Migration على Microsoft Azure وإزاي نقلنا الـ Stack من اللابتوب للـ Cloud.\n"
        "بمجرد تغيير `STORAGE_BACKEND=adls` في `.env`، المنصة كلها بتحوّل مسارات Bronze وSilver وGold وCheckpoints وTrino Metastore على **Azure ADLS Gen2 (`abfss://`)** بنفس الكود.\n"
        "بس النقل مكانش سهل؛ واجهنا 4 عقبات رئيسية:\n"
        "1) **Hierarchical Namespace (HNS)**: لازم يتفعل وقت إنشاء الـ Storage Account، لأن Blob Storage العادي مبيشغلش بروتوكول `abfss://`.\n"
        "2) **توصيل 3 Engines مختلفين بـ ADLS**: ظبطنا `hadoop-azure:3.3.4` لـ Spark، وعملنا `trino/entrypoint.sh` يحقن مفاتيح Azure في Trino وقت التشغيل، وكتبنا `adls_storage.py` لـ Airflow.\n"
        "3) **الشبكة والأمان**: فتح بورتات Airflow وTrino وSpark بأمان عن طريق Azure NSG IP Allowlists أو SSH Tunneling، وتوليد Fernet Key جديد.\n"
        "4) **ضغط الذاكرة (RAM Contention)**: تشغيل أكتر من 10 Containers مع بعض كان بيعمل OOM على الـ VMs الصغيرة.\n"
        "عشان كده استقرينا على **Azure VM `Standard_D4s_v5`** بمواصفات **4 vCPUs · 16 GB RAM · 128 GB Premium SSD** بنظام Ubuntu LTS في نفس الـ Region بتاعة ADLS، ومتوزع عليها الذاكرة زي ما واضح في الجدول (مع إمكانية الترقية لـ `Standard_D8s_v5` 32 GB لو هنعمل Backfill للـ 10 سنين كاملين)، واتأكدنا من الاتصال بـ `make verify-adls`.\n"
        "ودلوقتي جون هيعرض لنا شغل الـ Software Engineering Excellence في Git وGitHub وDocker وMakefile...",
    )

    # =========================================================================
    # SLIDE 15 — Section 10: Git, GitHub Governance & Kanban (Gon)
    # =========================================================================
    s15 = prs.slides.add_slide(blank_layout)
    add_chrome(
        s15,
        15,
        total_slides,
        "10 · GITHUB EXCELLENCE",
        "Engineering Excellence (1/2): Git, GitHub Governance & Kanban",
        "Strict .github/ templates, CODEOWNERS enforcement, PR guardrails, and documented Kanban tracking.",
        "Gon",
    )

    add_card_header(
        s15,
        0.45,
        0.98,
        4.75,
        6.00,
        "Git & GitHub Discipline",
        accent=C_BTC,
        title_size=14,
    )
    add_bullets(
        s15,
        0.60,
        1.46,
        4.45,
        5.40,
        [
            (
                "Enforced .github/CODEOWNERS:",
                "Routes every PR review through * @gon20000 before merging into main.",
            ),
            (
                "Structured Issue Templates:",
                "bug_report.md (logs, repro steps, target bugfix/ branch) & feature_request.md (tools, deliverable, acceptance criteria).",
            ),
            (
                "PR Template & Data Guardrails:",
                "PULL_REQUEST_TEMPLATE.md enforces summary + closes #issue + Data Engineering Checklist: DECIMAL(18,8), UTC 1s alignment, cross-DB dbt, k.x: true, make lint & make test.",
            ),
            (
                "Branch Naming Convention:",
                "feature/<issue>-<desc>, bugfix/<issue>-<desc>, docs/<desc>.",
            ),
            (
                "Automated Quality Gates:",
                "pre-commit + ruff formatting + pytest unit/hardening suites (make test, make lint).",
            ),
            (
                "GitHub Projects Kanban:",
                "Every task tracked from Backlog -> In Progress -> Review -> Done with linked PRs & docs.",
            ),
        ],
        size=10,
        space_after=7,
        accent_color=C_BTC,
    )

    # 2x2 Visual Grid on Right
    add_screenshot_slot(
        s15,
        "github_kanban.png",
        5.38,
        0.98,
        3.66,
        2.92,
        "[1] GitHub Project Kanban Board",
        "Screenshot of GitHub Projects board showing Issues & PRs across columns.",
        accent=C_CYAN,
    )
    add_screenshot_slot(
        s15,
        "github_pr_template.png",
        9.22,
        0.98,
        3.66,
        2.92,
        "[2] PR Template & Review History",
        "Screenshot of a merged PR with Data Engineering Guardrails checklist & approval.",
        accent=C_EMERALD,
    )
    add_screenshot_slot(
        s15,
        "github_codeowners.png",
        5.38,
        4.06,
        3.66,
        2.92,
        "[3] CODEOWNERS & Issue Templates",
        "Screenshot of .github/CODEOWNERS & Issue Templates in GitHub UI.",
        accent=C_VIOLET,
    )
    add_screenshot_slot(
        s15,
        "pytest_lint_checks.png",
        9.22,
        4.06,
        3.66,
        2.92,
        "[4] pytest & ruff / pre-commit Checks",
        "Screenshot of `make test` & `make lint` passing cleanly in terminal.",
        accent=C_BTC,
    )

    set_notes(
        s15,
        "المشروع ده مكناش بنكتب فيه كود وبس؛ إحنا أدارناه بمعايير Software Engineering محترمة من أول يوم على Git وGitHub:\n"
        "- فرضنا `.github/CODEOWNERS` بحيث مفيش أي كود يدخل `main` من غير Code Review.\n"
        "- عملنا Issue Templates منظمة للـ Bug Reports والـ Feature Requests عشان كل مهمة يتحدد فيها المطلوب والـ Acceptance Criteria واسم الـ Branch.\n"
        "- والـ Pull Request Template فيه Checklist إلزامي للـ Data Engineering Guardrails: هل الأسعار `DECIMAL(18,8)`؟ هل التوقيت UTC 1-second؟ هل الـ Streaming بيفلتر `k.x == true`؟ وهل `make lint` و`make test` نجحوا؟\n"
        "- وكل المهام موثقة ومتابعة على GitHub Projects Kanban Board خطوة بخطوة زي ما هو موضح في الصور.",
    )

    # =========================================================================
    # SLIDE 16 — Section 10: Makefile, Docker Compose & README (Gon)
    # =========================================================================
    s16 = prs.slides.add_slide(blank_layout)
    add_chrome(
        s16,
        16,
        total_slides,
        "10 · INFRA & DOCS",
        "Engineering Excellence (2/2): Makefile, Docker Compose & README",
        "Profile-isolated containers, single-command developer workflows, and comprehensive project documentation.",
        "Gon",
    )

    add_card_header(
        s16,
        0.45,
        0.98,
        4.05,
        5.98,
        "Modular Docker Compose",
        accent=C_CYAN,
        title_size=13,
    )
    add_bullets(
        s16,
        0.60,
        1.44,
        3.75,
        5.40,
        [
            (
                "5 Isolated Profiles:",
                "streaming, batch, orchestration, analytics, and full-stack — spin up only the layers you need.",
            ),
            (
                "DRY YAML Anchors:",
                "x-airflow-common and x-spark-common share env, volumes, and network configs cleanly.",
            ),
            (
                "Official Apache Images:",
                "apache/kafka:3.7.0 (KRaft), apache/spark:3.5.0, apache/airflow:2.10.2, trinodb/trino:440.",
            ),
            (
                "Healthchecks & Shutdown:",
                "Every critical service exposes healthchecks; kafka-producer has stop_grace_period: 30s for zero-loss flushing.",
            ),
            (
                "Unified Permissions:",
                "AIRFLOW_UID + DATA_GID keep host & container Delta writes collaborative.",
            ),
        ],
        size=10,
        space_after=6,
        accent_color=C_CYAN,
    )

    add_card_header(
        s16,
        4.68,
        0.98,
        4.05,
        5.98,
        "Developer-First Makefile",
        accent=C_EMERALD,
        title_size=13,
    )
    add_styled_table(
        s16,
        4.82,
        1.46,
        3.77,
        5.36,
        ["Command", "Purpose"],
        [
            ["make init", "Create .env, data dirs, pre-commit"],
            ["make build", "Build Airflow, dbt & Producer images"],
            ["make up-full", "Launch entire Lakehouse stack"],
            ["make up-stream", "Speed layer only (Kafka + Spark)"],
            ["make up-orch", "Postgres + Airflow + Spark + Trino"],
            ["make spark-init", "Init empty Silver Delta table"],
            ["make spark-batch", "Ingest explicit CSVs to Silver"],
            ["make verify-adls", "Smoke-test Spark + Delta on ADLS"],
            ["make dbt-run", "Run Gold Star Schema models"],
            ["make dbt-test", "Fast routine tests (excl full_scan)"],
            ["make dbt-test-full", "Full 315M-style test suite"],
            ["make test / lint", "Run pytest & pre-commit ruff"],
        ],
        [1.52, 2.25],
        font_size=8.5,
        mono_cols={0},
    )

    add_card_header(
        s16,
        8.91,
        0.98,
        3.97,
        2.78,
        "Showcase README & Docs",
        accent=C_BTC,
        title_size=13,
    )
    add_bullets(
        s16,
        9.06,
        1.44,
        3.67,
        2.22,
        [
            (
                "Crystal-Clear README.md:",
                "Tech badges, problem summary, animated architecture SVGs, interactive HTML explorer, port map & SSH cloud guide.",
            ),
            (
                "Full Data Contracts:",
                "Dedicated docs for Bronze Batch, Bronze Streaming, Gold Star Schema & naming_conventions.md.",
            ),
        ],
        size=10,
        space_after=6,
        accent_color=C_BTC,
    )

    add_screenshot_slot(
        s16,
        "github_readme_docker.png",
        8.91,
        3.90,
        3.97,
        3.06,
        "[5] README.md & docker compose ps",
        "Screenshot of GitHub README showcase or `docker compose --profile full-stack ps` healthy containers.",
        accent=C_BTC,
    )

    set_notes(
        s16,
        "وبنفس المستوى من الاحترافية بنينا الـ Infrastructure والـ Documentation:\n"
        "- في `docker-compose.yml`، فصلنا الخدمات لـ **5 Profiles** (`streaming`, `batch`, `orchestration`, `analytics`, `full-stack`) مع YAML Anchors عشان منكررش الإعدادات، وHealthchecks لكل خدمة، و`stop_grace_period: 30s` للـ Producer.\n"
        "- وعشان أي مطور يشغّل المنصة في دقايق، عملنا **`Makefile`** بيختصر كل الأوامر المعقدة في Shortcut واحد: `make init && make build && make up-full`، وكمان أوامر جاهزة لـ `make verify-adls` و`make test` و`make lint` و`make dbt-test`.\n"
        "- ووثقنا المشروع بالكامل في `README.md` شامل بالـ Diagrams التفاعلية، ومعاها Data Dictionaries لكل طبقة.\n"
        "ودلوقتي يوسف هيكلمنا عن التحسينات المستقبلية اللي مخططين لها...",
    )

    # =========================================================================
    # SLIDE 17 — Section 11: Future Enhancements (Youssef)
    # =========================================================================
    s17 = prs.slides.add_slide(blank_layout)
    add_chrome(
        s17,
        17,
        total_slides,
        "11 · FUTURE WORK",
        "Future Enhancements & Production Roadmap",
        "Planned storage optimization, full CI/CD automation, governance upgrades, and ML extensions.",
        "Youssef",
    )

    roadmap = [
        (
            "1. Bronze CSV -> Gzip Compression Post-Ingestion",
            "STORAGE EFFICIENCY (~70-85% SAVINGS)",
            C_EMERALD,
            [
                (
                    "Problem:",
                    "Raw historical 1s CSVs in Bronze consume large disk / ADLS capacity once already merged into Silver Delta.",
                ),
                (
                    "Enhancement:",
                    "Add an Airflow post-Spark task to compress ingested Bronze CSVs into .csv.gz (or archive tier) while retaining raw auditability and replay capability.",
                ),
            ],
        ),
        (
            "2. Full CI/CD Pipeline (GitHub Actions)",
            "AUTOMATED QUALITY & DEPLOYMENT",
            C_CYAN,
            [
                (
                    "CI on Every PR:",
                    "Run make lint (ruff/pre-commit), make test (pytest), dbt compile / sqlfluff checks, and Docker image build verification automatically.",
                ),
                (
                    "CD on Merge to main:",
                    "Push versioned container images and trigger zero-downtime rolling updates on the Azure VM via SSH/Ansible or GitHub Runner.",
                ),
            ],
        ),
        (
            "3. Multi-Symbol Expansion & Catalog Upgrade",
            "HORIZONTAL DOMAIN & GOVERNANCE SCALE",
            C_BTC,
            [
                (
                    "Multi-Pair Ingestion:",
                    "Activate the existing SYMBOLS array (BTCUSDT, ETHUSDT, SOLUSDT) in producer & add symbol partitioning.",
                ),
                (
                    "Enterprise Catalog:",
                    "Upgrade Trino File Metastore to Unity Catalog, Apache Polaris, or Hive Metastore for multi-team RBAC & lineage.",
                ),
            ],
        ),
        (
            "4. Predictive ML & Real-Time Anomaly Alerting",
            "QUANTITATIVE INTELLIGENCE ON GOLD",
            C_VIOLET,
            [
                (
                    "Volatility & Regime ML:",
                    "Train gradient-boosted / sequence models on fct_btc_klines_1s features (RSI, taker imbalance, realized vol) to forecast volatility spikes.",
                ),
                (
                    "Live Alerting:",
                    "Push instant Slack/Telegram alerts when is_volatility_spike or extreme_wick_flag triggers in real time.",
                ),
            ],
        ),
    ]

    for idx, (title, tag, col, items) in enumerate(roadmap):
        r = idx // 2
        c = idx % 2
        cx = 0.45 + c * 6.32
        cy = 1.00 + r * 3.04
        add_card_header(s17, cx, cy, 6.11, 2.86, title, accent=col, title_size=13)
        add_pill(
            s17,
            cx + 0.14,
            cy + 0.48,
            3.20,
            0.26,
            tag,
            fill=C_CARD_ALT,
            line=col,
            text_color=col,
            size=8.5,
        )
        add_bullets(
            s17,
            cx + 0.14,
            cy + 0.84,
            5.83,
            1.92,
            items,
            size=10.5,
            space_after=6,
            accent_color=col,
        )

    set_notes(
        s17,
        "شكراً يا جون. بالنسبة للتحسينات المستقبلية (Future Enhancements) اللي خططنا لها عشان نرفع المنصة لمستوى Enterprise الكامل:\n"
        "1) **ضغط ملفات الـ Bronze CSVs لـ Gzip (`.csv.gz`) بعد استخدامها**: بمجرد ما PySpark Batch ينضف الـ CSV ويدمجه في Silver، نقدر نضغط الـ CSV في الخلفية كـ `.csv.gz` — ده هيوفر من 70% لـ 85% من مساحة الـ Disk أو ADLS مع الحفاظ على الداتا الخام كـ Audit trail.\n"
        "2) **تفعيل CI/CD كامل بـ GitHub Actions**: أي Pull Request يتفتح يشغّل `make lint` و`make test` و`dbt compile` أوتوماتيك، ولما يتعمل Merge على `main` يبني الصور ويرفع التحديثات على الـ Azure VM تلقائياً.\n"
        "3) **التوسع لعملات تانية وترقية الـ Catalog**: إحنا أصلاً مجهزين `SYMBOLS` كـ Array في الـ Producer، فنقدر نضيف `ETHUSDT` و`SOLUSDT`، ونرقّي Trino File Metastore لـ Unity Catalog أو Hive Metastore لإدارة الصلاحيات.\n"
        "4) **نماذج Machine Learning والتنبيه اللحظي**: نستخدم Features طبقة الـ Gold في تدريب نماذج تتنبأ بالـ Volatility Spikes ونبعت Alerts فورية.\n"
        "ودلوقتي زياد هياخدنا في الـ Live Demo العملي...",
    )

    # =========================================================================
    # SLIDE 18 — Section 12: Live Demo (Ziad)
    # =========================================================================
    s18 = prs.slides.add_slide(blank_layout)
    add_chrome(
        s18,
        18,
        total_slides,
        "12 · LIVE DEMO",
        "Live Demo: Local Sample Run & Azure-Connected Power BI",
        "Two-stage live verification: (1) Local end-to-end sample execution, (2) Launching Power BI linked to Azure Cloud Storage.",
        "Ziad",
    )

    add_card_header(
        s18,
        0.45,
        0.98,
        6.20,
        3.55,
        "Stage 1 — Local End-to-End Run on Data Sample",
        accent=C_CYAN,
        title_size=14,
    )
    add_bullets(
        s18,
        0.62,
        1.44,
        5.86,
        3.00,
        [
            (
                "1. Stack Health & Streaming:",
                "Verify containers via `docker compose --profile full-stack ps` + live Binance ticks in `btc-ws-producer` & 5s Spark Streaming batches (:8081).",
            ),
            (
                "2. Bounded Batch & Cosmos Run (:8085):",
                "Trigger `download_binance_btcusdt_historical` / `daily_btc_batch_and_dbt` on a sample date range; inspect expanded Astronomer Cosmos DbtTaskGroup.",
            ),
            (
                "3. Zero-Copy Trino Gold Query (:8082):",
                "Query `delta.gold.fct_btc_klines_1s` joined with `dim_date` & `dim_market_regime` directly in Trino.",
            ),
        ],
        size=10.5,
        space_after=7,
        accent_color=C_CYAN,
    )

    add_card_header(
        s18,
        0.45,
        4.66,
        6.20,
        2.32,
        "Stage 2 — Launch BI Connected to Azure Cloud Storage",
        accent=C_BTC,
        title_size=14,
    )
    add_bullets(
        s18,
        0.62,
        5.12,
        5.86,
        1.78,
        [
            (
                "Open Azure-Linked Power BI Report:",
                "Launch the Azure-connected local Power BI Desktop `.pbix` pointing directly to our Azure Cloud Storage / VM Gold layer.",
            ),
            (
                "Interactive Cross-Filtering:",
                "Slice by UTC/Cairo hours and `dim_market_regime` (e.g. Overbought, Extreme Volatility) to inspect live KPIs, Buy Pressure % & RSI Momentum.",
            ),
        ],
        size=10.5,
        space_after=7,
        accent_color=C_BTC,
    )

    add_image_fitted(
        s18,
        SCREENSHOTS_DIR / "trino_gold_query.png",
        6.83,
        0.98,
        6.05,
        6.00,
        bg_card=C_CARD_ALT,
        border=C_EMERALD,
        pad=0.06,
    )
    add_pill(
        s18,
        7.00,
        1.10,
        3.25,
        0.28,
        "Trino 440 Live Query Execution Preview",
        fill=C_BG,
        line=C_EMERALD,
        text_color=C_EMERALD,
        size=9,
    )

    set_notes(
        s18,
        "ودلوقتي ننتقل للـ **Live Demo** العملي على خطوتين:\n"
        "**الخطوة الأولى — تشغيل محلي على عينة داتا (Local Sample Run):**\n"
        "- هنفتح Airflow على `localhost:8085` ونشوف الـ 3 DAGs شغالين، ونشغل عينة تاريخية محدودة في `daily_btc_batch_and_dbt` ونتابع الـ Cosmos Task Group.\n"
        "- هنبص سريعاً على Spark Master UI (`:8081`) والـ Live Streaming Producer، وننفذ Query مباشر على Trino (`:8082`) يربط `fct_btc_klines_1s` مع `dim_date` و`dim_market_regime`.\n"
        "**الخطوة الثانية — فتح الـ Power BI المربوط بـ Azure Cloud Storage:**\n"
        "- هنفتح نسخة Power BI Desktop المربوطة مباشرة بـ Azure Cloud Storage / الـ VM بتاعتنا، ونجرب الـ Slicers على الـ Market Regimes والتوقيت عشان نشوف تفاعل كل الرسوم البيانية والـ KPIs لايف.\n"
        "*(ابدأ الـ Demo دلوقتي)*",
    )

    # =========================================================================
    # SLIDE 19 — Section 13: Thank You & Questions (All Team)
    # =========================================================================
    s19 = prs.slides.add_slide(blank_layout)
    add_chrome(
        s19,
        19,
        total_slides,
        "13 · Q&A",
        "Thank You — Questions & Committee Discussion",
        "Every team member is ready to deep-dive into their owned layers, design tradeoffs, and live implementation.",
        "All Team",
    )

    add_textbox(
        s19,
        0.45,
        1.15,
        12.43,
        0.72,
        "Thank You for Your Time & Evaluation!",
        size=30,
        bold=True,
        color=C_BTC,
        align=PP_ALIGN.CENTER,
    )
    add_textbox(
        s19,
        0.45,
        1.85,
        12.43,
        0.40,
        "Who to address for deep-dive technical questions:",
        size=13,
        color=C_SUB,
        align=PP_ALIGN.CENTER,
    )

    qa_cards = [
        (
            "Gon",
            C_BTC,
            "Architecture & Ingestion",
            "Problem, Medallion/Delta vs DuckDB, WebSocket + Tenacity, Kafka KRaft (24h, 3p), GitHub, Makefile & Docker Compose",
        ),
        (
            "Youssef",
            C_CYAN,
            "Bronze Batch & Roadmap",
            "Binance Vision DAG, Monthly+Daily 10d fallback, SHA-256 & zip-bomb guards, deduplication, Future Gzip & CI/CD",
        ),
        (
            "Sabry",
            C_EMERALD,
            "PySpark Batch & Silver",
            "Bronze Historical Data Dict, ms/µs & DECIMAL(18,8) cleaning, --initial-load vs MERGE, OPTIMIZE & weekly 168h VACUUM",
        ),
        (
            "Ahmed",
            C_VIOLET,
            "Gold, dbt, MetricFlow & Azure",
            "Kimball Star Schema, 360-row carry-over, Trino File Metastore, Cosmos, tag:full_scan, MetricFlow & Azure VM migration",
        ),
        (
            "Ziad",
            C_AZURE,
            "Streaming, Power BI & Demo",
            "Streaming Bronze Data Dict, Spark Streaming vs basic consumer, (year, month) MERGE, 15 DAX measures, Dual BI & Live Demo",
        ),
    ]
    for i, (name, col, area, topics) in enumerate(qa_cards):
        qx = 0.45 + i * 2.51
        add_card_header(s19, qx, 2.50, 2.37, 3.65, name, accent=col, title_size=16)
        add_textbox(
            s19, qx + 0.12, 2.98, 2.13, 0.42, area, size=11, bold=True, color=C_TEXT
        )
        add_textbox(s19, qx + 0.12, 3.48, 2.13, 2.50, topics, size=10, color=C_SUB)

    add_rect(s19, 0.45, 6.32, 12.43, 0.66, fill=C_CARD_ALT, line=C_BORDER)
    add_textbox(
        s19,
        0.65,
        6.40,
        12.0,
        0.50,
        "Repository: github.com/Gon20000/Bitcoin-Real-Time-Historical-Market-Analytics-Platform   ·   Apache 2.0 License",
        size=11,
        bold=True,
        color=C_CYAN,
        align=PP_ALIGN.CENTER,
        valign=MSO_ANCHOR.MIDDLE,
    )

    set_notes(
        s19,
        "شكراً جداً لحسن استماعكم ووقتكـم. إحنا الخمسة — جون، يوسف، صبري، أحمد، وزياد — جاهزين دلوقتي نستقبل أسئلة حضراتكم ونناقش أي تفاصيل تقنية في المعمارية أو الكود.",
    )

    prs.save(str(OUTPUT_PPTX))
    print(f"Successfully generated {OUTPUT_PPTX} ({len(prs.slides)} slides)")


if __name__ == "__main__":
    build_deck()
