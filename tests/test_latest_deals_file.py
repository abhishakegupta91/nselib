from unittest.mock import MagicMock, patch

import pytest

from nselib import capital_market
from nselib.capital_market import network

CSV = (
    "Date,Symbol,Security Name,Client Name,Buy/Sell,Quantity Traded,Trade Price / Wght. Avg. Price,Remarks\n"
    "15-DEC-2026,AARNAV,Aarnav Fashions Limited,JASH SUMIT AGARWAL,BUY,540000,36.81,-\n"
    "15-DEC-2026,ABC,Abc Ltd,SOME FUND,SELL,\"1,20,000\",10.5,-\n"
)


def _resp(text, status=200):
    r = MagicMock(); r.status_code = status; r.content = text.encode()
    return r


def test_reads_every_row_with_the_json_column_names():
    with patch.object(network, "nse_urlfetch", return_value=_resp(CSV)):
        df = capital_market.latest_deals_file("bulk")
    assert len(df) == 2
    assert list(df.columns)[:8] == ["Date", "Symbol", "SecurityName", "ClientName", "Buy/Sell",
                                   "QuantityTraded", "TradePrice/Wght.Avg.Price", "Remarks"]


def test_no_records_is_empty_and_kind_is_checked():
    empty = "Date,Symbol,Security Name,Client Name,Buy/Sell,Quantity Traded,Trade Price / Wght. Avg. Price\nNO RECORDS,,,,,,\n"
    with patch.object(network, "nse_urlfetch", return_value=_resp(empty)):
        assert capital_market.latest_deals_file("block").empty
    with pytest.raises(ValueError):
        capital_market.latest_deals_file("short")
