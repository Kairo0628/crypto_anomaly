import asyncio
import json
from datetime import datetime

from confluent_kafka import Producer

from config import BOOTSTRAP_SERVERS, TOPIC_RAW, TOPIC_ANOMALY, CRYPTO_PARTITION_MAP, RAW_SCHEMA, ANOMALY_SCHEMA

PRODUCE_RETRY = 3

producer = Producer(
        {
            'bootstrap.servers': BOOTSTRAP_SERVERS,

            # 프로듀서 설정
            
            # 주요 설정 기준
            # 1. Low Latency: 가상 화폐는 빠르게 변화되므로 실시간성이 중요함
            # 2. Durability : 유실된 메시지가 이상 데이터였다면 이상 감지라는 목적 달성 불가
            # 3. Idempotence: 데이터가 중복되면 처리 지연 및 이상 감지가 여러번 발생할 수 있음
            # 1 = 3 > 2 실시간성이 더 중요하므로 재시도 횟수를 제한하여 유실 방지를 느슨하게 설정
            
            'enable.idempotence': True,
            'acks': -1,
            'max.in.flight.requests.per.connection': 5,
            'compression.type': 'lz4',

            'linger.ms': 5,
            'batch.size': 6000, # Raw: 약 1.73KB(3개 정도), Anomaly: 약 880B(6개 정도)
            'retries': 4,
            'retry.backoff.ms': 100,
            'retry.backoff.max.ms': 400,
            'request.timeout.ms': 1000,
            'delivery.timeout.ms': 10000,
        }
    )

class MessageCounter:
    """
    전송된 메시지 카운트 클래스
    프로듀서의 on_delivery_callback 함수를 여기서 정의
    """

    def __init__(self):
        self.msg_count = 0

    def delivery_callback(self, err, msg):
        if err:
            print(f'메시지 전송 실패. Topic: {msg.topic()}, Error: {err}')
        
            return
        
        self.msg_count += 1
        if self.msg_count % 1_000 == 0:
            print(f'토픽 {msg.topic()}의 {self.msg_count}개 메시지 전송 완료.')
            print(f'최근 전송 메시지: {msg.value()}')

raw_counter = MessageCounter()
anomaly_counter = MessageCounter()

async def produce_trade(msg):
    """
    원본 토픽 및 이상 감지 토픽 메시지 전송
    """

    msg['source'] = 'websocket'
    code = msg['code']
    partition = CRYPTO_PARTITION_MAP[code]

    anomaly_msg = {
        'code': code,
        'trade_price': msg['trade_price'],
        'trade_volume': msg['trade_volume'],
        'trade_timestamp': msg['trade_timestamp'],
        'timestamp': msg['timestamp'],
        'ask_bid': msg['ask_bid'],
        'sequential_id': msg['sequential_id'],
        'source': msg['source'],
        'start': int(datetime.now().timestamp()),
    }

    anomaly_with_schema = {
        'schema': {
        'type': 'struct',
        'name': TOPIC_ANOMALY,
        'optional': False,
        'fields': ANOMALY_SCHEMA
        },
        'payload': anomaly_msg
    }

    producer.produce(
        topic = TOPIC_ANOMALY,
        key = code.encode(),
        value = json.dumps(anomaly_with_schema).encode(),
        partition = partition,
        on_delivery = anomaly_counter.delivery_callback,
    )

    msg_with_schema = {
        'schema': {
        'type': 'struct',
        'name': TOPIC_RAW,
        'optional': False,
        'fields': RAW_SCHEMA
        },
        'payload': msg
    }

    producer.produce(
        topic = TOPIC_RAW,
        key = code.encode(),
        value = json.dumps(msg_with_schema).encode(),
        partition = partition,
        on_delivery = raw_counter.delivery_callback,
    )

    producer.poll(0)

async def produce_backfill(code, trades):
    """
    누락된 메시지 전송
    과거 시점의 누락된 데이터이므로 이상 감지 데이터로는 전송하지 않음

    누락된 데이터가 많은 경우 처리 시간이 오래 걸릴 수 있으므로 500건 처리 후 다른 태스크에 양보
    """
    partition = CRYPTO_PARTITION_MAP[code]

    for i, trade in enumerate(trades):
        msg_with_schema = {
            'schema': {
            'type': 'struct',
            'name': TOPIC_RAW,
            'optional': False,
            'fields': RAW_SCHEMA
            },
            'payload': trade
        }

        producer.produce(
            topic = TOPIC_RAW,
            key = code.encode(),
            value = json.dumps(msg_with_schema).encode(),
            partition = partition,
            on_delivery = raw_counter.delivery_callback,
        )

        # 누락 데이터가 많은 경우, 다른 태스크에 일부 양보
        if i % 500 == 0:
            producer.poll(0)
            await asyncio.sleep(0)

    producer.poll(0)
