import pytest

from screener.data import schema


def test_is_common_stock_accepts_four_digit_codes_only():
    assert schema.is_common_stock("2330")
    assert schema.is_common_stock("0050")  # 舊程式的規則就是「4 碼數字」，ETF 由後續步驟自然淘汰
    assert not schema.is_common_stock("006201")
    assert not schema.is_common_stock("00950B")
    assert not schema.is_common_stock("2330A")
    assert not schema.is_common_stock("")


def test_clean_id_strips_padding():
    assert schema.clean_id("2330  ") == "2330"
    assert schema.clean_id(" 6488") == "6488"
    assert schema.clean_id(2330) == "2330"


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("1,234.50", 1234.5),
        ("565.0000", 565.0),
        ("87.78%", 87.78),
        (" 12 ", 12.0),
        (-3, -3.0),
        ("+1.5", 1.5),
    ],
)
def test_to_float_parses_exchange_number_formats(raw, expected):
    assert schema.to_float(raw) == expected


@pytest.mark.parametrize("raw", ["--", "-", "", " ", None, "X", "除權息", "N/A"])
def test_to_float_returns_none_for_placeholders(raw):
    # 停牌、無成交、不計算本益比等情況，交易所用符號佔位；不得變成 0
    assert schema.to_float(raw) is None


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("115/12/02", "2026-12-02"),
        ("1151202", "2026-12-02"),
        ("115年11月02日", "2026-11-02"),
        ("99/01/05", "2010-01-05"),
    ],
)
def test_roc_to_iso(raw, expected):
    assert schema.roc_to_iso(raw) == expected


def test_roc_to_iso_rejects_garbage():
    with pytest.raises(ValueError):
        schema.roc_to_iso("2026-12-02")


@pytest.mark.parametrize("raw", ["115/13/45", "115/02/30", "1150000", "115年00月10日"])
def test_roc_to_iso_rejects_impossible_dates(raw):
    with pytest.raises(ValueError, match="民國日期"):
        schema.roc_to_iso(raw)


def test_iso_formatters():
    assert schema.iso_to_compact("2026-12-02") == "20261202"
    assert schema.iso_to_slash("2026-12-02") == "2026/12/02"


def test_every_table_has_primary_key_columns_defined():
    for name, spec in schema.TABLES.items():
        for key in spec["pk"]:
            assert key in spec["columns"], f"{name} 的主鍵 {key} 不在欄位定義中"


def test_empty_frame_has_table_columns():
    frame = schema.empty_frame("daily_bars")
    assert list(frame.columns) == list(schema.TABLES["daily_bars"]["columns"])
    assert frame.empty
