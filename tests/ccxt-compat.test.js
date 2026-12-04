import test from 'node:test';
import assert from 'node:assert/strict';
import ccxt from 'ccxt';

test('installed CCXT exposes the REST and Pro constructors used by the gateway', async () => {
  assert.ok(ccxt.exchanges.includes('binance'));
  assert.equal(typeof ccxt.binance, 'function');
  assert.equal(typeof ccxt.pro?.binance, 'function');

  const exchange = new ccxt.pro.binance({ enableRateLimit: true });
  assert.equal(exchange.has.fetchMarkets, true);
  assert.equal(typeof exchange.fetchTicker, 'function');
  assert.equal(typeof exchange.watchTicker, 'function');
  for (const method of [
    'fetchFundingRate',
    'fetchFundingRateHistory',
    'fetchOpenInterest',
    'fetchOpenInterestHistory',
    'fetchMarkPrice',
    'watchFundingRate',
    'watchMarkPrice',
  ]) {
    assert.equal(typeof exchange[method], 'function', `Expected CCXT Pro method ${method}`);
  }
  await exchange.close();
});
