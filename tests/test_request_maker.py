"""Unit tests for nselib.request_maker header consistency and cookie retry."""

from unittest.mock import MagicMock

from nselib import request_maker


def test_default_and_api_headers_share_user_agent():
    """NSE WAF rejects sessions whose User-Agent changes between cookie warmup and API calls."""
    assert request_maker.default_header["User-Agent"] == request_maker.header["User-Agent"]
    assert "application/json" in request_maker.header["Accept"]
    assert "Sec-Fetch-Mode" not in request_maker.header
    assert request_maker.header["Referer"] == "https://www.nseindia.com/"


def test_nse_fetcher_warms_cookies_and_retries_on_403(monkeypatch):
    """NSEFetcher warms origin_url when cookies are empty and retries once on 403."""
    fake_session = MagicMock()
    fake_session.cookies = {}
    ok_resp = MagicMock(status_code=200)
    forbidden_resp = MagicMock(status_code=403)
    home_resp = MagicMock(status_code=200)

    fake_session.get.side_effect = [home_resp, forbidden_resp, home_resp, ok_resp]
    monkeypatch.setattr(request_maker.NSEFetcher, "get_session", classmethod(lambda cls: fake_session))

    resp = request_maker.nse_urlfetch("https://www.nseindia.com/api/allIndices")
    assert resp is ok_resp
    assert fake_session.get.call_count == 4
