"""網頁版的參數：只新增、數值與設計文件第 9 節一致；Jinja2 明列在 requirements.txt；產生的網站不進版本庫。"""
from pathlib import Path

from config import settings

ROOT = Path(__file__).resolve().parents[3]

EXPECTED = {
    "web_history_days": 60,
    "web_stock_url": "https://tw.stock.yahoo.com/quote/{stock_id}",
    "web_pages_project": "stock-screener",
    "web_wrangler_version": "4.20.0",
    "web_npx_path": "/Users/qiuyixuan/.nvm/versions/node/v20.19.2/bin/npx",
    "web_site_dir": settings.PROJECT_ROOT / "data" / "site",
    "web_top_n": 5,
}


def test_web_parameters_match_the_design():
    assert settings.WEB_PARAMS == EXPECTED


def test_web_parameters_stay_out_of_the_screening_parameters():
    assert [key for key in settings.SCREENING_PARAMS if key.startswith("web_")] == []


def test_jinja2_is_listed_in_requirements_and_the_site_is_ignored():
    requirements = (ROOT / "requirements.txt").read_text(encoding="utf-8").splitlines()
    ignored = (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    assert "Jinja2>=3.1" in requirements
    assert "data/site/" in ignored and "data/.site-*" in ignored
