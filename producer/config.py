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

RAW_SCHEMA = [
    {'type': 'string',  'optional': False,  'field': 'type'},
    {'type': 'string',  'optional': False, 'field': 'code'},
    {'type': 'int64',   'optional': True,  'field': 'timestamp'},
    {'type': 'string',  'optional': False,  'field': 'trade_date'},
    {'type': 'string',  'optional': False,  'field': 'trade_time'},
    {'type': 'int64',   'optional': False, 'field': 'trade_timestamp'},
    {'type': 'int64', 'optional': False, 'field': 'trade_price'},
    {'type': 'double', 'optional': False, 'field': 'trade_volume'},
    {'type': 'string',  'optional': False, 'field': 'ask_bid'},
    {'type': 'int64', 'optional': False,  'field': 'prev_closing_price'},
    {'type': 'string',  'optional': False,  'field': 'change'},
    {'type': 'int64', 'optional': False,  'field': 'change_price'},
    {'type': 'int64',   'optional': False, 'field': 'sequential_id'},
    {'type': 'int64', 'optional': True,  'field': 'best_ask_price'},
    {'type': 'double', 'optional': True,  'field': 'best_ask_size'},
    {'type': 'int64', 'optional': True,  'field': 'best_bid_price'},
    {'type': 'double', 'optional': True,  'field': 'best_bid_size'},
    {'type': 'string',  'optional': True,  'field': 'stream_type'},
    {'type': 'string',  'optional': False,  'field': 'source'},
]

ANOMALY_SCHEMA = [
    {'type': 'string',  'optional': False, 'field': 'code'},
    {'type': 'int64',  'optional': False, 'field': 'trade_price'},
    {'type': 'double',  'optional': False, 'field': 'trade_volume'},
    {'type': 'int64',  'optional': False, 'field': 'trade_timestamp'},
    {'type': 'int64',  'optional': False, 'field': 'timestamp'},
    {'type': 'string',  'optional': False, 'field': 'ask_bid'},
    {'type': 'int64',  'optional': False, 'field': 'sequential_id'},
    {'type': 'string',  'optional': False, 'field': 'source'},
    {'type': 'int64',  'optional': False, 'field': 'start'},
]
