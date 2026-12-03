"""大盤環境的參數：只新增、數值與設計文件第 4 節一致。"""
from config.settings import SCREENING_PARAMS

EXPECTED = {
    "env_ma_periods": [20, 60, 240],
    "env_high_low_days": 250,
    "env_turnover_avg_days": 20,
    "env_margin_change_days": 5,
    "env_foreign_sum_days": [5, 20],
    "env_percentile_days": 250,
    "env_percentile_min_days": 60,
}


def test_environment_parameters_match_the_design():
    assert {key: SCREENING_PARAMS[key] for key in EXPECTED} == EXPECTED


def test_environment_parameters_are_the_only_env_keys():
    assert sorted(key for key in SCREENING_PARAMS if key.startswith("env_")) == sorted(EXPECTED)
