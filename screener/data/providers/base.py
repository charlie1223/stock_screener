"""資料來源的共用元件：例外類別與帶節流、重試的 HTTP 用戶端。"""
from __future__ import annotations

import time
from urllib.parse import urlparse

import requests

HEADERS = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"}


class ProviderError(Exception):
    """資料來源發生錯誤（連線失敗、HTTP 非 200）。"""


class NoDataError(ProviderError):
    """該日期沒有資料：假日，或資料尚未發布。不是錯誤。"""


class FormatError(ProviderError):
    """回應格式與預期不符：欄位改名、表格找不到、不是 JSON。"""


class MarketNotOpenError(ProviderError):
    """交易所還沒發布今天的開盤資料（盤前回應）。不是格式錯誤，也不是連線失敗：開盤後再執行即可。"""


def require_fields(fields, expected, source: str) -> None:
    """確認回應含有需要的欄位，否則丟出指名缺少欄位的 FormatError。"""
    present = {str(f).strip() for f in fields}
    missing = [name for name in expected if name not in present]
    if missing:
        raise FormatError(f"{source} 缺少欄位：{'、'.join(missing)}（實際欄位：{'、'.join(sorted(present))}）")


class HttpClient:
    # 交易所網站對連續請求較敏感，間隔拉長
    DEFAULT_INTERVALS = {"www.twse.com.tw": 2.0}

    def __init__(
        self,
        session=None,
        *,
        default_interval: float = 1.0,
        intervals: dict[str, float] | None = None,
        retries: int = 2,
        timeout: float = 30,
        sleep=time.sleep,
        clock=time.monotonic,
    ):
        self._session = session or requests.Session()
        self._default_interval = default_interval
        self._intervals = {**self.DEFAULT_INTERVALS, **(intervals or {})}
        self._retries = retries
        self._timeout = timeout
        self._sleep = sleep
        self._clock = clock
        self._last_request: dict[str, float] = {}

    def _wait(self, host: str) -> None:
        interval = self._intervals.get(host, self._default_interval)
        last = self._last_request.get(host)
        if last is not None:
            remaining = interval - (self._clock() - last)
            if remaining > 0:
                self._sleep(remaining)
        self._last_request[host] = self._clock()

    def _get(self, url: str, params):
        host = urlparse(url).netloc
        last_error: Exception | None = None
        for _ in range(self._retries + 1):
            self._wait(host)
            try:
                response = self._session.get(url, params=params, headers=HEADERS, timeout=self._timeout)
            except requests.RequestException as exc:
                last_error = exc
                continue
            if response.status_code != 200:
                last_error = ProviderError(f"HTTP {response.status_code}")
                continue
            return response
        raise ProviderError(f"{url} 連線失敗（已重試 {self._retries} 次）：{last_error}") from last_error

    def get_json(self, url: str, params=None):
        response = self._get(url, params)
        try:
            return response.json()
        except ValueError as exc:
            raise FormatError(f"{url} 回應不是 JSON：{response.text[:120]!r}") from exc

    def get_text(self, url: str, params=None, encoding: str | None = None) -> str:
        response = self._get(url, params)
        if encoding:
            response.encoding = encoding
        return response.text
