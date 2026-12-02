import pandas as pd
import pytest

from screener.screeners.base import Screener, Verdict


class ByPrice(Screener):
    """價格 >= 門檻通過；價格為負代表沒有資料。"""

    name = "價格門檻"

    def evaluate(self, row, ctx):
        if row["price"] < 0:
            return Verdict.no_data()
        if row["price"] >= self.params["min_price"]:
            return Verdict.passed(margin_over=row["price"] - self.params["min_price"])
        return Verdict.rejected()


CANDIDATES = pd.DataFrame({"stock_id": ["A", "B", "C", "D"], "price": [10.0, 3.0, -1.0, 7.0]})


def test_screen_splits_pass_reject_and_no_data():
    result = ByPrice({"min_price": 5}).screen(CANDIDATES, ctx=None)
    assert list(result.passed["stock_id"]) == ["A", "C", "D"]       # 預設保留無資料
    assert result.rejected == ["B"]
    assert result.no_data == ["C"]


def test_screen_can_drop_no_data():
    result = ByPrice({"min_price": 5}).screen(CANDIDATES, ctx=None, on_no_data="drop")
    assert list(result.passed["stock_id"]) == ["A", "D"]
    assert result.no_data == ["C"]


def test_info_becomes_columns_on_passed_rows():
    result = ByPrice({"min_price": 5}).screen(CANDIDATES, ctx=None)
    passed = result.passed.set_index("stock_id")
    assert passed.loc["A", "margin_over"] == 5.0
    assert pd.isna(passed.loc["C", "margin_over"])                  # 無資料的列沒有這個值
    assert list(result.passed["price"]) == [10.0, -1.0, 7.0]        # 原有欄位保留、順序不變


def test_empty_candidates_return_empty_result_with_columns():
    result = ByPrice({"min_price": 5}).screen(CANDIDATES.iloc[0:0], ctx=None)
    assert result.passed.empty and list(result.passed.columns) == ["stock_id", "price"]
    assert result.rejected == [] and result.no_data == []


def test_invalid_on_no_data_is_rejected():
    with pytest.raises(ValueError, match="on_no_data"):
        ByPrice({"min_price": 5}).screen(CANDIDATES, ctx=None, on_no_data="maybe")


def test_exception_in_evaluate_names_the_stock():
    class Broken(Screener):
        name = "壞掉的"

        def evaluate(self, row, ctx):
            raise KeyError("missing")

    with pytest.raises(RuntimeError, match="壞掉的.*A"):
        Broken({}).screen(CANDIDATES, ctx=None)
