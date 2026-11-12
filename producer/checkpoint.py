"""
체크포인트(토픽 파티션별 가장 마지막 메시지)를 가져오는 코드

체크포인트는 sequential_id, trade_timestamp를 가져온다.
Backfill 과정 중 데이터 수집 종료 기준이 된다.

단독 실행: python checkpoint.py
"""

import json
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from config import BOOTSTRAP_SERVERS, TOPIC_RAW, CRYPTO_PARTITION_MAP

# 최초 실행(토픽 및 파티션이 없는 경우)에 대한 방어
_NOT_FOUNT_CODES = (
    KafkaError.UNKNOWN_TOPIC_OR_PART,
    KafkaError._UNKNOWN_TOPIC,
    KafkaError._UNKNOWN_PARTITION
)

def _is_not_found(err):
    return err is not None and err.code() in _NOT_FOUNT_CODES

def get_existing_partitions(consumer: Consumer, topic):
    """
    브로커에 실제 존재하는 파티션들을 반환
    """

    metadata = consumer.list_topics(topic = topic, timeout = 10)
    topic_metadata = metadata.topics.get(topic)

    if topic_metadata is None or _is_not_found(topic_metadata.error):
        
        return set()
    
    if topic_metadata.error is not None:
        raise KafkaException(topic_metadata.error)
    
    return set(topic_metadata.partitions.keys())

def read_last_message(consumer: Consumer, topic, partition, timeout = 10.):
    """
    파티션의 가장 마지막 메시지를 반환
    """

    tp = TopicPartition(topic, partition)

    try:
        low, high = consumer.get_watermark_offsets(tp)

    except KafkaException as e:
        if _is_not_found(e.args[0]):

            return None
        
    # 비어있는 경우
    if high <= low:
        
        return None
    
    consumer.assign([TopicPartition(topic, partition, high - 1)])

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        msg = consumer.poll(0.)

        if msg is None:
            continue

        if msg.error():
            raise RuntimeError(f'파티션 {partition} 읽기 오류. {msg.error()}')
        
        return json.loads(msg.value())['payload']
    
    raise TimeoutError(f'파티션 {partition} 메시지를 시간 내에 읽지 못했습니다.')

def get_checkpoints(topic = TOPIC_RAW, partition_map = CRYPTO_PARTITION_MAP):
    """
    모든 파티션의 가장 마지막 메시지를 읽음
    None = 체크포인트 없음
    """

    consumer = Consumer(
        {
            'bootstrap.servers': BOOTSTRAP_SERVERS,
            'group.id': 'checkpoint_group',
            'enable.auto.commit': False
        }
    )

    checkpoints = {}

    try:
        existing = get_existing_partitions(consumer, topic = topic)

        if not existing:
            print(f'토픽 {topic}이 존재하지 않습니다.')

            return {code: None for code in partition_map}
        
        for code, partition in partition_map.items():
            if partition not in existing:
                print(f'파티션 {partition}이 토픽 {topic}에 존재하지 않습니다. 종목: {code}')

                checkpoints[code] = None

                continue

            msg = read_last_message(consumer, topic, partition)
            if msg is None:
                checkpoints[code] = None

                continue
                

            if msg.get('code') != code:
                raise ValueError(f'파티션에 포함된 종목이 맞지 않습니다. 예상: {code}, 실제: {msg.get('code')}')
            
            checkpoints[code] = {
                'sequential_id': msg['sequential_id'],
                'trade_timestamp': msg['trade_timestamp']
            }

    finally:
        consumer.close()

    return checkpoints

if __name__ == '__main__':
    for code, cp in get_checkpoints().items():
        print(code, cp)
