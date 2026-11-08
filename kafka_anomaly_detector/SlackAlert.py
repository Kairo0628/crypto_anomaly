"""
이상 감지된 경우 메시지를 받아 Slack Webhook으로 알림을 전송
Slack으로 알림을 보내는 것은 오류가 발생해도 중지하지 않도록 함
"""

from datetime import datetime, timedelta
import os
import requests

from dotenv import load_dotenv

load_dotenv()

SLACK_URL = os.getenv('SLACK_URL')

def send_slack_alert(msg):
    if 'price' in msg['anomaly_type']:
        anomaly_type = '가격 급등' if msg['change_rate'] > 0 else '가격 급락'
        emoji = ':moneybag:'
        rate = '최근 가격대비 변화율'
    
    else:
        anomaly_type = '거래량 이상'
        emoji = ':whale2:'
        rate = '최근 전체 거래대금 대비 비율'

    second_timestamp = datetime.fromtimestamp(msg['trade_timestamp'] // 1000)
    ymd = second_timestamp.date()
    hms = (second_timestamp + timedelta(hours = 9)).time()

    params = {
        'text': f'''*{msg['code']} 종목 {anomaly_type} 감지*
        - :calendar: 거래 일시: {ymd} {hms}
        - :dollar: 체결가: {msg['trade_price']}
        - :receipt: 거래량: {msg['trade_volume']}
        - :bar_chart: {rate}: {msg['change_rate']}
        - :id: 거래 ID: {msg['sequential_id']}''',
        
        'username': 'Alert Bot',
        'icon_emoji': emoji
    }

    try:
        requests.post(url = SLACK_URL, json = params, timeout = 3)
    
    except Exception:
        print('Slack 전송 도중 오류 발생')

if __name__ == '__main__':

    msg = {
        'anomaly_type': 'price',
        'code': 'KRW-BTC',
        'trade_timestamp': int(datetime.now().timestamp() * 1000),
        'trade_price': 10_000_000,
        'trade_volume': 30.1564,
        'change_rate': 14,
        'sequential_id': '테스트 메시지'
    }
    send_slack_alert(msg)

    msg = {
        'anomaly_type': 'price',
        'code': 'KRW-BTC',
        'trade_timestamp': int(datetime.now().timestamp() * 1000),
        'trade_price': 10_000_000,
        'trade_volume': 30.1564,
        'change_rate': -10,
        'sequential_id': '테스트 메시지'
    }
    send_slack_alert(msg)

    msg = {
        'anomaly_type': 'volume',
        'code': 'KRW-BTC',
        'trade_timestamp': int(datetime.now().timestamp() * 1000),
        'trade_price': 10_000_000,
        'trade_volume': 30.1564,
        'change_rate': 14,
        'sequential_id': '테스트 메시지'
    }
    send_slack_alert(msg)
