from collections import deque
from collections.abc import Iterator
from datetime import datetime
import traceback
import json

from pyspark import SparkConf
from pyspark.sql import SparkSession, Row
import pyspark.sql.functions as f
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

WINDOW_LENGTH = 60
MIN_BASE_AMOUNT = 10_000_000
COOLDOWN = 60
VOLUME_THRESHOLD = 33
PRICE_THRESHOLD = 1.

BOOTSTRAP_SERVERS = 'broker1:9092,broker2:9092,broker3:9092'
INPUT_TOPIC = 'anomaly_trade'
OUTPUT_TOPIC = 'anomaly_spark'

CRYPTO_PARTITION_MAP = {
    'KRW-BTC': 0,
    'KRW-ETH': 1,
    'KRW-XRP': 2,
    'KRW-SOL': 3
}

ALERT_SCHEMA = {
    'type': 'struct',
    'name': 'anomaly_spark',
    'optional': False,
    'fields': [
        {'type': 'string', 'optional': False, 'field': 'code'},
        {'type': 'int64', 'optional': False, 'field': 'trade_price'},
        {'type': 'double', 'optional': False, 'field': 'trade_volume'},
        {'type': 'int64',  'optional': False, 'field': 'trade_timestamp'},
        {'type': 'int64',  'optional': False,  'field': 'timestamp'},
        {'type': 'string', 'optional': False, 'field': 'ask_bid'},
        {'type': 'int64',  'optional': False, 'field': 'sequential_id'},
        {'type': 'string', 'optional': False,  'field': 'source'},
        {'type': 'string', 'optional': False, 'field': 'anomaly_type'},
        {'type': 'double', 'optional': False, 'field': 'change_rate'},
    ],
}

class AnomalyDetector(StatefulProcessor):
    def __init__(self, run_id):
        """
        run_id: 이상감지 프로세스가 중단되었다가 다시 실행되는 경우
                카프카와 동일하게 동작되도록 상태 변수를 초기화하는 역할
        """

        super().__init__()
        self.run_id = run_id

        print('Run ID:', self.run_id)

    def init(self, handle: StatefulProcessorHandle):
        """
        상태 변수 정의
        1. self.run_state: 상태 변수 기록용. 이전 상태 변수와 새로운 상태 변수를 비교하여 초기화하는 역할
        2. self.volume_window: 거래량 윈도우 ([timestamp, ask_bid, amount])
        3. self.price_window: 체결가 윈도우 ([timestamp, price])

        체결가 윈도우의 price를 Spark로 읽는 경우 소수점이 존재하여 LongType 불가능
        -> DoubleType으로 받고 int()로 강제 타입 캐스팅

        Spark는 이상감지시 알림을 전송하지 않으므로 쿨다운은 주석 처리함
        """

        self.handle = handle

        run_id_schema = StructType([StructField('run_id', LongType(), True)])
        self.run_state = handle.getValueState('run_id', run_id_schema)

        volume_window_schema = StructType(
            [
                StructField('timestamp', LongType(), True),
                StructField('ask_bid', StringType(), True),
                StructField('amount', DoubleType(), True),
            ]
        )
        #cooldown_schema = StructType([StructField('cooldown', LongType(), True)])

        self.volume_window = handle.getListState('volume_window', volume_window_schema)
        #self.volume_cooldown = handle.getValueState('volume_cooldown', cooldown_schema)

        price_window_schema = StructType(
            [
                StructField('timestamp', LongType(), True),
                StructField('price', DoubleType(), True),
            ]
        )
        #price_cooldown_schema = StructType([StructField('cooldown', LongType(), True)])

        self.price_window = handle.getListState('price_window', price_window_schema)
        #self.price_cooldown = handle.getValueState('price_cooldown', cooldown_schema)

    def handleInputRows(self, key, rows, timerValues) -> Iterator[Row]:
        """
        입력 배치 처리
        for 반복문을 이용하여 rows의 개별 객체 단위 처리(메시지 단위 처리)
        카프카 컨슈머 기반 이상감지 프로세스와 동일 로직

        상태 변수는 배치당 한 번만 불러오고, 배치에 포함된 모든 메시지 처리 후 갱신
        """

        if self.run_state.exists():
            run_id = self.run_state.get()[0]
        else:
            run_id = None

        if run_id != self.run_id:
            self.volume_window.clear()
            self.price_window.clear()
            self.run_state.update((self.run_id, ))

            print(key[0], '상태 변수 초기화')

        # 상태 변수 가져오기
        volume_window = deque()
        if self.volume_window.exists():
            for i in self.volume_window.get():
                volume_window.append([i[0], i[1], i[2]])
            #volume_cooldown = self.volume_cooldown.get()

        price_window = deque()
        if self.price_window.exists():
            for i in self.price_window.get():
                price_window.append([i[0], i[1]])
            #price_cooldown = self.price_cooldown.get()

        # 이상 감지 시작
        output = []
        sorted_rows = sorted(rows, key = lambda row: [row.trade_timestamp, row.sequential_id])
        for row in sorted_rows:
            if volume_window and row.trade_timestamp < volume_window[-1][0]:
                continue

            trade_price = row.trade_price
            trade_volume = row.trade_volume
            trade_timestamp = row.trade_timestamp
            ask_bid = row.ask_bid
            amount = trade_price * trade_volume

            # 거래량 이상 감지
            limit = trade_timestamp - WINDOW_LENGTH * 1000
            while volume_window and volume_window[0][0] < limit:
                volume_window.popleft()

            if volume_window and volume_window[-1][0] == trade_timestamp and volume_window[-1][1] == ask_bid:
                volume_window[-1][2] += amount
            else:
                volume_window.append([trade_timestamp, ask_bid, amount])
            total_amount = sum(i[2] for i in volume_window)

            curr_amount = volume_window[-1][2]
            amount_rate = curr_amount / total_amount * 100
            #is_cooldown = not volume_cooldown or timestamp - volume_cooldown >= COOLDOWN * 1000

            #if volume_rate >= VOLUME_THRESHOLD and is_cooldown:
            if amount_rate >= VOLUME_THRESHOLD and total_amount - curr_amount >= MIN_BASE_AMOUNT:
                output.append(
                    Row(
                        code = key[0],
                        trade_price = int(trade_price),
                        trade_volume = trade_volume,
                        trade_timestamp = trade_timestamp,
                        timestamp = row.timestamp,
                        ask_bid = ask_bid,
                        sequential_id = row.sequential_id,
                        source = row.source,
                        anomaly_type = 'volume',
                        change_rate = round(amount_rate, 4),
                    )
                )

            # 체결가 이상 감지
            while price_window and price_window[0][0] < limit:
                price_window.popleft()
                
            if price_window:
                _, ref_price = price_window[0]
                price_change_rate = (trade_price - ref_price) / ref_price * 100
                #is_cooldown = not price_cooldown or timestamp - price_cooldown >= COOLDOWN * 1000

                #if abs(price_change_rate) >= PRICE_THRESHOLD and is_cooldown:
                if abs(price_change_rate) >= PRICE_THRESHOLD:
                    output.append(
                        Row(
                            code = key[0],
                            trade_price = int(trade_price),
                            trade_volume = trade_volume,
                            trade_timestamp = trade_timestamp,
                            timestamp = row.timestamp,
                            ask_bid = ask_bid,
                            sequential_id = row.sequential_id,
                            source = row.source,
                            anomaly_type = 'price',
                            change_rate = round(price_change_rate, 4),
                        )
                    )
            
            price_window.append([trade_timestamp, trade_price])

        self.volume_window.put([(i[0], i[1], i[2], ) for i in volume_window])
        self.price_window.put([(i[0], i[1], ) for i in price_window])

        yield from iter(output)

if __name__ == '__main__':

    conf = SparkConf()
    conf.set('spark.app.name', 'PySpark Anomaly Detector')
    conf.set('spark.master', 'local[4]')
    conf.set('spark.sql.shuffle.partitions', '4')
    conf.set('spark.sql.streaming.stateStore.providerClass',
             'org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider')
    
    spark = SparkSession.builder\
        .config(conf = conf)\
        .getOrCreate()
    
    spark.sparkContext.setLogLevel('WARN')

    input_df = spark.readStream\
        .format('kafka')\
        .option('kafka.bootstrap.servers', BOOTSTRAP_SERVERS)\
        .option('subscribe', INPUT_TOPIC)\
        .option('startingOffsets', 'earliest')\
        .load()
    
    input_schema = StructType(
        [
            StructField('code', StringType(), True),
            StructField('trade_price', DoubleType(), True),
            StructField('trade_volume', DoubleType(), True),
            StructField('trade_timestamp', LongType(), True),
            StructField('timestamp', LongType(), True),
            StructField('ask_bid', StringType(), True),
            StructField('sequential_id', LongType(), True),
            StructField('source', StringType(), True),    
        ]
    )
    # 브로커에 적재된 메시지는 {"schema": ..., "payload": ...} 형태
    envelope_schema = StructType([StructField('payload', input_schema, True)])
    
    output_schema = StructType(
        [
            StructField('code', StringType(), True),
            StructField('trade_price', LongType(), True),
            StructField('trade_volume', DoubleType(), True),
            StructField('trade_timestamp', LongType(), True),
            StructField('timestamp', LongType(), True),
            StructField('ask_bid', StringType(), True),
            StructField('sequential_id', LongType(), True),
            StructField('source', StringType(), True),
            StructField('anomaly_type', StringType(), True),
            StructField('change_rate', DoubleType(), True),
        ]
    )
    
    # 출력 데이터의 형태를 {"schema":..., "payload": ...} 형태로 지정
    schema_prefix = '{"schema":' + json.dumps(ALERT_SCHEMA) + ',"payload":'

    # 출력 메시지가 브로커에 적재될 파티션 명시
    partition_map = f.create_map(*[
        x for code, partition in CRYPTO_PARTITION_MAP.items()
        for x in (f.lit(code), f.lit(partition))
    ])

    try:
        print('Spark 이상 감지 시작')

        query = input_df.select(f.from_json(f.col('value').cast('string'), schema = envelope_schema).alias('value'))\
                    .select(f.col('value.payload.*'))\
                    .groupby('code')\
                    .transformWithState(
                        statefulProcessor = AnomalyDetector(run_id = int(datetime.now().timestamp())),
                        outputStructType = output_schema,
                        outputMode = 'update',
                        timeMode = 'None'
                    )\
                    .select(f.col('code').alias('key'),
                            f.concat(f.lit(schema_prefix),
                                     f.to_json(f.struct('*')),
                                     f.lit('}')).alias('value'),
                            f.to_json(f.struct('*')).alias('value'),
                            partition_map[f.col('code')].cast('int').alias('partition'))\
                    .writeStream\
                    .format('kafka')\
                    .option('kafka.bootstrap.servers', BOOTSTRAP_SERVERS)\
                    .option('topic', OUTPUT_TOPIC)\
                    .option('checkpointLocation', '/opt/spark/spark-checkpoint')\
                    .start()
        
        query.awaitTermination()
    
    except Exception:
        print('이상 감지 도중 오류 발생')
        traceback.print_exc()

        raise

    except KeyboardInterrupt:
        print('이상 감지 종료')

    finally:
        spark.stop()
