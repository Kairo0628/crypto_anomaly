import asyncio

import aiohttp

from config import REST_URL

class RateLimiter:
    """
    공통 요청 제한 리미터

    Upbit API: 초당 최대 10회 호출 가능
    """

    # 초당 8회로 제한
    def __init__(self, per_sec = 8):
        self.interval = 1 / per_sec
        self._lock = asyncio.Lock()
        self._next_allowed = 0.

    async def wait(self):
        async with self._lock:
            loop = asyncio.get_running_loop()
            now = loop.time()
            delay = self._next_allowed - now

            if delay > 0:
                await asyncio.sleep(delay)
                now = loop.time()

            self._next_allowed = now + self.interval
    
def normalize_api_trade(msg):
    """
    API를 이용해 받은 메시지를 Websocket으로 받은 메시지와 동일한 형태로 변환
    """

    if msg['change_price'] > 0:
        change = 'RISE'
    elif msg['change_price'] == 0:
        change = 'EVEN'
    else:
        change = 'FALL'

    return {
        'type': 'trade',
        'code': msg['market'],
        'timestamp': None,
        'trade_date': msg['trade_date_utc'],
        'trade_time': msg['trade_time_utc'],
        'trade_timestamp': msg['timestamp'],
        'trade_price': msg['trade_price'],
        'trade_volume': msg['trade_volume'],
        'ask_bid': msg['ask_bid'],
        'prev_closing_price': msg['prev_closing_price'],
        'change': change,
        'change_price': abs(msg['change_price']),
        'sequential_id': msg['sequential_id'],
        'best_ask_price': None,
        'best_ask_size': None,
        'best_bid_price': None,
        'best_bid_size': None,
        'stream_type': None,
        'source': 'api'
    }

async def fetch_trades(
    session: aiohttp.ClientSession,
    limiter: RateLimiter,
    code,
    cursor = None
):
    """
    최신 -> 과거 순서로 체결 데이터 수집
    종목별 개별 데이터 수집
    """

    params = {
        'market': code,
        'count': 500
    }

    if cursor is not None:
        params['cursor'] = cursor

    backoff = 2
    for _ in range(3):
        await limiter.wait()

        try:
            async with session.get(url = REST_URL, params = params) as response:
                if response.status == 200:
                    return await response.json()
                
                if response.status == 429 or response.status == 500:
                    print(f'{code} API 요청 실패. {backoff}초 후 재시도')

                else:
                    body = await response.text()

                    raise RuntimeError(f'API 오류: {response.status}: {body}. {code} 요청 실패. {backoff}초 후 재시도')
                
        except (aiohttp.ClientError, asyncio.TimeoutError) as e:
            print(f'{code} API 요청 중 네트워크 오류. {e}. {backoff}초 후 재시도')

        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 8)

    raise RuntimeError(f'{code} API 수집 실패')

async def backfill_code(session, limiter, code, anchor_id, checkpoint):
    """
    anchor_id: 가장 처음 수신한 메시지의 sequential_id. 데이터 수집 시작점
    sequential_id: checkpoint['sequential_id'] 또는 None. None인 경우 Backfill하지 않음. 데이터 수집 종료 기준점

    return: list, status
        complete: 체크포인트와 만난 경우
        gap: 체크포인트를 만나지 못했지만 조회 범위 초과 (MAX_PAGES = 10, 1회 조회 시 500건. 5,000건 이전)
        anomaly: 체크포인트 시간보다 더 과거인 경우
        limit: 최대 수집량 도달 (MAX_TRADE_SIZE = 5,000건)
        init: 체크포인트가 없는 경우
    """

    MAX_PAGES = 10
    MAX_TRADE_SIZE = 5000

    if checkpoint is None:
        return [], 'init'
    
    collected = []
    cursor = anchor_id
    status = 'gap'

    for _ in range(MAX_PAGES):
        rows = await fetch_trades(session, limiter, code, cursor = cursor)

        if not rows:
            break

        stop = False
        for row in rows:
            if row['sequential_id'] == checkpoint['sequential_id']:
                status, stop = 'complete', True
                break

            if row['timestamp'] < checkpoint['trade_timestamp']:
                status, stop = 'anomaly', True
                break

            collected.append(normalize_api_trade(row))

        if stop:
            break

        if len(collected) >= MAX_TRADE_SIZE:
            status = 'limit'
            break

        cursor = rows[-1]['sequential_id']
    
    return collected, status
