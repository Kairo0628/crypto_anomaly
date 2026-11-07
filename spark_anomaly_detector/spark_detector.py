from collections import deque
from collections.abc import Iterator
from datetime import datetime
import traceback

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

class AnomalyDetector(StatefulProcessor):
    def init(self, handle: StatefulProcessorHandle):
        self.handle = handle

        # 1. 거래량
        # - window(timestamp, ask_bid, amount)
        # - total
        # - cooldown
        #
        # 2. 체결가
        # - window(timestamp, price)
        # - cooldown 담을 곳

        volume_window_schema = StructType(
            [
                StructField('timestamp', LongType(), True),
                StructField('ask_bid', StringType(), True),
                StructField('amount', DoubleType(), True),
            ]
        )
        volume_total_schema = StructType([StructField('total', DoubleType(), True)])
        #cooldown_schema = StructType([StructField('cooldown', LongType(), True)])

        self.volume_window = handle.getListState('volume_window', volume_window_schema)
        self.volume_total = handle.getValueState('volume_total', volume_total_schema)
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
        output = []

        for row in rows:
            trade_price = row.trade_price
            trade_volume = row.trade_volume
            timestamp = row.trade_timestamp
            ask_bid = row.ask_bid

            amount = trade_price * trade_volume

            # 거래량 이상 감지
            volume_window = deque()
            if self.volume_window.exists():
                for i in self.volume_window.get():
                    volume_window.append([i[0], i[1], i[2]])
                volume_total = self.volume_total.get()[0]
                #volume_cooldown = self.volume_cooldown.get()

            else:
                volume_total = 0
                #volume_cooldown = 0

            limit = timestamp - WINDOW_LENGTH * 1000
            while volume_window and volume_window[0][0] < limit:
                volume_total -= volume_window.popleft()[2]

            if volume_window and volume_window[-1][0] == timestamp and volume_window[-1][1] == ask_bid:
                volume_window[-1][2] += amount
            else:
                volume_window.append([timestamp, ask_bid, amount])
            self.volume_window.put([(i[0], i[1], i[2], ) for i in volume_window])

            volume_total += amount
            self.volume_total.update((volume_total, ))

            curr_amount = volume_window[-1][2]
            base_amount = volume_total - curr_amount

            volume_rate = curr_amount / volume_total * 100
            #is_cooldown = not volume_cooldown or timestamp - volume_cooldown >= COOLDOWN * 1000

            #if volume_rate >= VOLUME_THRESHOLD and is_cooldown:
            if volume_rate >= VOLUME_THRESHOLD and base_amount >= MIN_BASE_AMOUNT:
                output.append(
                    Row(
                        code = key[0],
                        trade_price = trade_price,
                        trade_volume = trade_volume,
                        trade_timestamp = timestamp,
                        timestamp = row.timestamp,
                        ask_bid = ask_bid,
                        sequential_id = row.sequential_id,
                        source = row.source,
                        start = row.start,
                        anomaly_type = 'volume',
                        change_rate = round(volume_rate, 4),
                        end = int(datetime.now().timestamp())
                    )
                )

            # 체결가 이상 감지
            price_window = deque()
            if self.price_window.exists():
                for i in self.price_window.get():
                    price_window.append([i[0], i[1]])
                #price_cooldown = self.price_cooldown.get()
            
            #else:
                #price_cooldown = 0

                while price_window and price_window[0][0] < limit:
                    price_window.popleft()
                
                _, ref_price = price_window[0]
                price_change_rate = (trade_price - ref_price) / ref_price * 100
                #is_cooldown = not price_cooldown or timestamp - price_cooldown >= COOLDOWN * 1000

                #if abs(price_change_rate) >= PRICE_THRESHOLD and is_cooldown:
                if abs(price_change_rate) >= PRICE_THRESHOLD:
                    output.append(
                        Row(
                            code = key[0],
                            trade_price = trade_price,
                            trade_volume = trade_volume,
                            trade_timestamp = timestamp,
                            timestamp = row.timestamp,
                            ask_bid = ask_bid,
                            sequential_id = row.sequential_id,
                            source = row.source,
                            start = row.start,
                            anomaly_type = 'price',
                            change_rate = round(price_change_rate, 4),
                            end = int(datetime.now().timestamp())
                        )
                    )
            
            price_window.append([timestamp, trade_price])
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
        .option('subscribe', 'anomaly_trade')\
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
            StructField('sequential_id', StringType(), True),
            StructField('source', StringType(), True),
            StructField('start', LongType(), True),      
        ]
    )
    
    output_schema = StructType(
        [
            StructField('code', StringType(), True),
            StructField('trade_price', DoubleType(), True),
            StructField('trade_volume', DoubleType(), True),
            StructField('trade_timestamp', LongType(), True),
            StructField('timestamp', LongType(), True),
            StructField('ask_bid', StringType(), True),
            StructField('sequential_id', StringType(), True),
            StructField('source', StringType(), True),
            StructField('start', LongType(), True),
            StructField('anomaly_type', StringType(), True),
            StructField('change_rate', DoubleType(), True),
            StructField('end', LongType(), True),
        ]
    )

    try:
        print('Spark 이상 감지 시작')

        query = input_df.select(f.from_json(f.col('value').cast('string'), schema = input_schema).alias('values'))\
                    .select(f.col('values.*'))\
                    .groupby('code')\
                    .transformWithState(
                        statefulProcessor = AnomalyDetector(),
                        outputStructType = output_schema,
                        outputMode = 'update',
                        timeMode = 'None'
                    )\
                    .select(f.col('code').alias('key'),
                            f.to_json(f.struct('*')).alias('value'))\
                    .writeStream\
                    .format('kafka')\
                    .option('kafka.bootstrap.servers', BOOTSTRAP_SERVERS)\
                    .option('topic', 'anomaly_spark')\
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
