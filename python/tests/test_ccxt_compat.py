async def test_ccxt_async_and_pro_expose_contract_market_methods():
    import ccxt.async_support as ccxt_async
    import ccxt.pro as ccxt_pro

    assert "binance" in ccxt_async.exchanges
    rest_exchange = ccxt_async.binance({"enableRateLimit": True})
    pro_exchange = ccxt_pro.binance({"enableRateLimit": True})
    try:
        assert rest_exchange.has.get("fetchMarkets") is True
        for method in (
            "fetch_funding_rate",
            "fetch_funding_rate_history",
            "fetch_open_interest",
            "fetch_open_interest_history",
            "fetch_mark_price",
        ):
            assert callable(getattr(rest_exchange, method, None))

        for method in ("watch_funding_rate", "watch_mark_price"):
            assert callable(getattr(pro_exchange, method, None))
    finally:
        await rest_exchange.close()
        await pro_exchange.close()
