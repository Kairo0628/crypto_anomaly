"""
코드 실행: python -u main.py

1. 체크포인트 가져오기 (raw_trade 토픽의 각 파티션별 가장 마지막 Offset 위치 메시지 읽어오기)
2. queue, gate, anchor 생성
    - queue: 종목별 메시지를 담는 큐
    - gate: backfill이 종료되고 최신 메시지 적재 시작을 알리는 센서 (publisher 동작 시작)
    - anchor: 각 종목별 첫 번째 메시지를 보관
3. Websocket 연결, 메시지 수신 시작
    anchor에 각 종목별 첫 번째 데이터의 sequential_id를 보관
4. 종목별 Backfill 수행. 최초 실행인 경우 수행하지 않음.
    Backfill은 첫 번째 메시지(anchor)의 sequential_id를 기준으로 수집을 시작하며
    체크포인트의 sequential_id를 만나면 종료됨
    Backfill이 완료되면 해당 종목의 gate를 set()
5. Backfill을 수행하는 동안 queue에 담아두었던 메시지를 브로커로 전달 및 메시지 수신 지속
"""

import asyncio
import json

import aiohttp
import websockets

from backfill import RateLimiter, backfill_code
from checkpoint import get_checkpoints
from config import CRYPTO_PARTITION_MAP, WS_MSG, WS_URI
from kafka_producer import produce_trade, produce_backfill, producer

async def receiver(queues: dict, anchors: dict):
    """
    메시지 수신
    queues: 종목별 메시지 큐
    anchors: 종목별 첫 번째 수신 메시지 전달 (Backfill 용)
    """
    
    backoff = 2

    while True:
        try:
            print('웹소켓 연결 시작')

            async with websockets.connect(uri = WS_URI) as ws:
                await ws.send(json.dumps(WS_MSG))

                print('웹소켓 연결 성공')

                backoff = 2

                while True:
                    msg = json.loads(await ws.recv())
                    code = msg['code']

                    if not anchors[code].done():
                        anchors[code].set_result(msg['sequential_id'])

                    queues[code].put_nowait(msg)

        except websockets.exceptions.ConnectionClosed:
            print('서버와의 연결이 끊어졌습니다.')

        print(f'{backoff}초 후 웹소켓 재접속 시도')
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 32)

async def publisher(code, queue: asyncio.Queue, gate: asyncio.Event):
    """
    게이트가 열릴 때까지 대기 -> 큐를 비우며 메시지 전송
    """

    await gate.wait()

    print(f'{code} 종목 메시지 전송 시작')

    while True:
        msg = await queue.get()

        try:
            await produce_trade(msg)

        finally:
            queue.task_done()

async def backfill_task(code, session, limiter, checkpoint, anchors, gates):
    """
    종목별 Backfill. 반드시 게이트를 열어 실행이 멈추지 않도록 한다.
    """

    try:
        if checkpoint is None:
            print(f'{code} status = init. Backfill 생략')

            return
        
        # 첫 메시지 수신 대기
        anchor_id = await anchors[code]

        print(f'{code} Backfill 시작. sequential_id: {anchor_id}')

        trades, status = await backfill_code(session, limiter, code, anchor_id, checkpoint)
        await produce_backfill(code, trades)

        print(f'{code} Backfill 종료. status = {status}, 수집: {len(trades)}건')
        if status in ('gap', 'anomaly', 'limit'):
            print(f'{code} Backfill이 불완전함')

    except Exception as e:
        print(f'{code} Backfill 실패. 실시간 수집 전환')
        print(e)

    finally:
        gates[code].set()

async def main():
    checkpoints = get_checkpoints()
    
    print('체크포인트: ', checkpoints)

    codes = list(CRYPTO_PARTITION_MAP.keys())

    loop = asyncio.get_running_loop()

    queues = {c: asyncio.Queue(maxsize = 10_000) for c in codes}
    gates = {c: asyncio.Event() for c in codes}
    anchors = {c: loop.create_future() for c in codes}

    limiter = RateLimiter()
    timeout = aiohttp.ClientTimeout(total = 10)

    async with aiohttp.ClientSession(timeout = timeout) as session:
        async with asyncio.TaskGroup() as group:
            group.create_task(receiver(queues, anchors))

            for c in codes:
                group.create_task(backfill_task(c, session, limiter, checkpoints.get(c), anchors, gates))
                group.create_task(publisher(c, queues[c], gates[c]))

if __name__ == '__main__':
    try:
        print('프로듀서 시작')

        asyncio.run(main())

    except KeyboardInterrupt:
        print('프로듀서 종료')

    finally:
        producer.flush()
