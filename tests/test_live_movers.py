from unittest.mock import MagicMock, patch

from nselib import capital_market


def _mock_resp(payload: dict) -> MagicMock:
    resp = MagicMock()
    resp.status_code = 200
    resp.json.return_value = payload
    return resp


def test_live_advances_handles_nested_advance_payload():
    payload = {"advance": {"count": {"Advances": 1}, "data": [{"symbol": "INFY", "pChange": 3.2}]}}
    with patch("nselib.capital_market.network.nse_urlfetch", return_value=_mock_resp(payload)):
        df = capital_market.live_advances()
    assert list(df["symbol"]) == ["INFY"]


def test_live_declines_handles_nested_decline_payload():
    payload = {"decline": {"count": {"Declines": 1}, "data": [{"symbol": "TCS", "pChange": -2.8}]}}
    with patch("nselib.capital_market.network.nse_urlfetch", return_value=_mock_resp(payload)):
        df = capital_market.live_declines()
    assert list(df["symbol"]) == ["TCS"]


def test_live_volume_gainers_handles_top_level_data_payload():
    payload = {"data": [{"symbol": "RELIANCE", "turnOver": 1200.5}]}
    with patch("nselib.capital_market.network.nse_urlfetch", return_value=_mock_resp(payload)):
        df = capital_market.live_volume_gainers()
    assert list(df["symbol"]) == ["RELIANCE"]
