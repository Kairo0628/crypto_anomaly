import uuid

BOOTSTRAP_SERVERS = 'broker1:9092,broker2:9092,broker3:9092'

TOPIC_RAW = 'raw_trade'
TOPIC_ANOMALY = 'anomaly_trade'

CRYPTO_PARTITION_MAP = {
    'KRW-BTC': 0,
    'KRW-ETH': 1,
    'KRW-XRP': 2,
    'KRW-SOL': 3
}

REST_URL = 'https://api.upbit.com/v1/trades/ticks'
WS_URI = 'wss://api.upbit.com/websocket/v1'
WS_MSG = [
        {'ticket': str(uuid.uuid4())},
        {
            'type': 'trade',
            'codes': list(CRYPTO_PARTITION_MAP.keys()),
            'is_only_realtime': True
        }
]
