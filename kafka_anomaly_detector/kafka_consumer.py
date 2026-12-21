"""
코드 실행: python -u kafka_consumer.py

메시지를 받아 트랜잭션 처리
각 메시지는 두 개의 이상 감지기를 통해 이상 여부 판단
alert: 이상 감지된 경우 update()의 결과는 dict. 그렇지 않으면 None
이상 감지된 메시지는 anomaly_kafka 토픽으로 재전송
트랜잭션이 실패하는 경우 consumer offset 되돌리기 및 감지기 메모리 복구
"""

import json
import traceback
from datetime import datetime

from confluent_kafka import Consumer, Producer, TopicPartition, KafkaException, KafkaError

from Detectors import PriceDetector, VolumeDetector
from SlackAlert import send_slack_alert

BOOTSTRAP_SERVERS = 'broker1:9092,broker2:9092,broker3:9092'
INPUT_TOPIC = 'anomaly_trade'
OUTPUT_TOPIC = 'anomaly_kafka'

MAX_TRANSACTION_SIZE = 100
MAX_TRANSACTION_SECONDS = 3.

CRYPTO_PARTITION_MAP = {
    'KRW-BTC': 0,
    'KRW-ETH': 1,
    'KRW-XRP': 2,
    'KRW-SOL': 3
}

consumer = Consumer(
    {
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'group.id': 'anomaly_detector',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False,
        'isolation.level': 'read_committed'
    }
)
consumer.subscribe([INPUT_TOPIC])

producer = Producer(
    {
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'transactional.id': 'anomaly_producer',
        'enable.idempotence': True,
        'acks': -1,
        'max.in.flight.requests.per.connection': 5
    }
)
producer.init_transactions()

def get_snapshots(detectors: list):
    price_snapshots = [detectors[0].snapshot(code) for code in CRYPTO_PARTITION_MAP.keys()]
    volume_snapshots = [detectors[1].snapshot(code) for code in CRYPTO_PARTITION_MAP.keys()]

    return price_snapshots, volume_snapshots


def restore_snapshots(detectors: list, price_snapshots: list, volume_snapshots: list):
    price_detector = detectors[0]
    for code, price_snapshot in zip(CRYPTO_PARTITION_MAP, price_snapshots):
        price_detector.restore(code, price_snapshot)

    volume_detector = detectors[1]
    for code, volume_snapshot in zip(CRYPTO_PARTITION_MAP, volume_snapshots):
        volume_detector.restore(code, volume_snapshot)


def main():
    try:
        print('이상 감지 시작')

        # 전체 메시지 카운터, 실행 상태 여부를 확인하기 위함
        all_msg_count = 0

        # 트랜잭션 시작 전 오프셋 기록
        first_offsets = {}
        # 트랜잭션 중간 오프셋 기록, 커밋 후 first_offsets에 값을 덮어씀
        next_offsets = {}
        slack_alerts = []

        detectors = [PriceDetector(), VolumeDetector()]

        # 트랜잭션 시작 전 윈도우 값 가져오기
        price_snapshots, volume_snapshots = get_snapshots(detectors)
        # 트랜잭션 시작 시간 및 트랜잭션 내부에서 처리한 메시지 수
        # 트랜잭션이 시작된지 3초가 지났거나 메시지를 100개 처리한 경우 커밋후 초기화
        transaction_start_time = datetime.now().timestamp()
        transaction_msg_count = 0
        producer.begin_transaction()

        # 트랜잭션이 시작되었는지 확인
        # 예외처리에서 트랜잭션이 시작된 상태라면 abort하기 위함
        in_transaction = True

        while True:
            msg = consumer.poll(0.)

            need_commit = False

            try:
                if msg is not None and msg.error():
                    print(f'메시지 소비중 오류 발생: {msg.error()}')

                elif msg is not None:
                    key = (msg.topic(), msg.partition())
                    first_offsets.setdefault(key, msg.offset())

                    data_with_schema = json.loads(msg.value().decode())
                    data = data_with_schema['payload']
                    schema = data_with_schema['schema']['fields']
                    code = data['code']

                    # 이상감지 수행
                    result = [detector.update(data) for detector in detectors]
                    detected = [(alert_msg, is_alert) for alert_msg, is_alert in result if alert_msg]

                    for alert_msg, _ in detected:
                        alert_msg_with_schema = {
                            'schema': {
                            'type': 'struct',
                            'name': OUTPUT_TOPIC,
                            'optional': False,
                            'fields': schema + [
                                {'type': 'string',  'optional': False, 'field': 'anomaly_type'},
                                {'type': 'double',  'optional': False, 'field': 'change_rate'},
                            ]
                            },
                            'payload': alert_msg
                        }
                        
                        producer.produce(
                            topic = OUTPUT_TOPIC,
                            key = code.encode(),
                            value = json.dumps(alert_msg_with_schema).encode(),
                            partition = CRYPTO_PARTITION_MAP[code],
                        )
                        
                    slack_alerts.extend(alert_msg for alert_msg, is_alert in result if is_alert)

                    # 트랜잭션의 첫 번째 메시지인 경우 시간 기록
                    if transaction_msg_count == 0:
                        transaction_start_time = datetime.now().timestamp()

                    next_offsets[key] = msg.offset() + 1
                    transaction_msg_count += 1

                    # 전체 메시지 처리 수 기록
                    all_msg_count += 1
                    if all_msg_count % 1_000 == 0:
                        print(f'{all_msg_count}건의 메시지 처리됨. 최근 메시지: {data}')

                    # 커밋 기준 1. 트랜잭션 내부에서 메시지를 100개 처리한 경우
                    if detected or transaction_msg_count >= MAX_TRANSACTION_SIZE:
                        need_commit = True

                # 커밋 기준 2. 트랜잭션이 3초 이상 지난 경우
                # 메시지가 들어오지 않더라도(msg is None) 시간이 지날 수 있으므로 반드시 수행
                if transaction_msg_count > 0 and (need_commit or
                    datetime.now().timestamp() - transaction_start_time >= MAX_TRANSACTION_SECONDS):

                    # 오프셋 갱신
                    producer.send_offsets_to_transaction(
                        [
                            TopicPartition(t, p, o) for (t, p), o in next_offsets.items()
                        ],
                        consumer.consumer_group_metadata()
                    )

                    producer.commit_transaction()
                    in_transaction = False

                    # 슬랙으로 알림 발생
                    for alert_msg in slack_alerts:
                        send_slack_alert(alert_msg)
                    slack_alerts = []

                    # 스냅샷을 커밋 이후로 업데이트
                    # 기록해둔 오프셋, 트랜잭션에서 처리된 메시지 수를 초기화
                    price_snapshots, volume_snapshots = get_snapshots(detectors)
                    first_offsets.clear()
                    next_offsets.clear()
                    transaction_msg_count = 0

                    # 트랜잭션 재시작
                    producer.begin_transaction()
                    in_transaction = True

            except Exception as e:
                print('이상감지 도중 오류 발생')
                traceback.print_exc()

                err = e.args[0] if isinstance(e, KafkaException) and e.args else e
                if isinstance(err, KafkaError) and not (err.retriable() or err.txn_requires_abort()):
                    print('이상감지 프로세스 복구 불가')
                    raise
                
                if in_transaction:
                    producer.abort_transaction()
                    in_transaction = False

                restore_snapshots(detectors, price_snapshots, volume_snapshots)

                for (topic, partition), offset in first_offsets.items():
                    consumer.seek(TopicPartition(topic, partition, offset))

                first_offsets.clear()
                next_offsets.clear()
                transaction_msg_count = 0

                producer.begin_transaction()
                in_transaction = True

    except KeyboardInterrupt:
        print('이상 감지 종료됨')

    finally:
        consumer.close()
    
if __name__ == '__main__':
    main()
