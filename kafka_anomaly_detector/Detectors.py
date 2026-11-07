from collections import deque

PRICE_WINDOW_LENGTH = 60.
PRICE_THRESHOLD = 1.
PRICE_COOLDOWN = 60.

VOLUME_WINDOW_LENGTH = 60.
VOLUME_THRESHOLD = 30.
VOLUME_COOLDOWN = 60.
MIN_BASE_AMOUNT = 10_000_000

class VolumeDetector:
    """
    거래량 이상 감지기
    종목별 1분 간격의 윈도우를 큐로 선언
    """

    def __init__(self,
                 window_length = VOLUME_WINDOW_LENGTH,
                 threshold = VOLUME_THRESHOLD,
                 cooldown = VOLUME_COOLDOWN,
                 min_base_amount = MIN_BASE_AMOUNT):
        self.window_length = window_length
        self.threshold = threshold
        self.cooldown = cooldown
        self.min_base_amount = min_base_amount

        self.windows = {} # {'code', 'ask_bid', 'amount'}
        self.totals = {} # 동일 윈도우(종목)의 amount 합계
        self.alert_time = {} # 각 종목별 가장 최근 이상 감지 시간

    def evict(self, code, window, timestamp):
        """
        새로 들어온 메시지의 timestamp 값을 받아 오래된 메시지 순서대로 확인하여
        1분(window_length)이 지난 경우 제거 및 총 거래 대금(totals) 갱신
        """

        limit = timestamp - self.window_length * 1000

        while window and window[0][0] < limit:
            self.totals[code] -= window.popleft()[2]

        if not window:
            self.totals[code] = 0.

    def snapshot(self, code):
        """
        종목 하나의 상태를 복제
        이상 감지 메시지의 전송(Transaction)이 실패한 경우, 스냅샷을 사용하여 복원
        """

        window = self.windows.get(code)

        return (
            [list(item) for item in window] if window is not None else None,
            self.totals.get(code),
            self.alert_time.get(code)    
        )
    
    def restore(self, code, snapshot):
        window, total, alert_time = snapshot

        if window is None:
            self.window.pop(code, None)
            self.totals.pop(code, None)
        else:
            self.windows[code] = deque(window)
            self.totals[code] = total

        if alert_time is None:
            self.alert_time.pop(code, None)
        else:
            self.alert_time[code] = alert_time

    def update(self, msg):
        """
        이상 감지 수행

        1. Window 업데이트 - 종목별 윈도우에 값을 추가하고 갱신한다.
            만약 이전 거래가 분할 거래였던 경우(동일 code 및 timestamp) 해당 값에 추가
        2. 총 거래 대금(totals) 업데이트
        3. 이상 감지
            - 현재 거래 대금이 총 거래 대금의 30% 이상인 경우
            - 종목별 cooldown이 지난 경우
            - 거래 대금 합계가 최소 10_000_000 이상인 경우(큐에 데이터가 적은 경우 감지되는 것을 방지)
        4. 이상 감지된 메시지에 이상 정보 및 비율을 추가하여 반환
        """

        code = msg['code']
        trade_timestamp = msg['trade_timestamp']
        ask_bid = msg['ask_bid']
        amount = msg['trade_price'] * msg['trade_volume']

        window = self.windows.setdefault(code, deque())
        self.totals.setdefault(code, 0.)

        if window and trade_timestamp < window[-1][0]:
            return None, None
        
        self.evict(code, window, trade_timestamp)

        if window and window[-1][0] == trade_timestamp and window[-1][1] == ask_bid:
            window[-1][2] += amount
        else:
            window.append([trade_timestamp, ask_bid, amount])

        self.totals[code] += amount

        current_amount = window[-1][2]
        total_amount = self.totals[code]
        base_amount = total_amount - current_amount

        if base_amount < self.min_base_amount:
            return None, None

        volume_change_rate = current_amount / total_amount * 100

        prev_alert_time = self.alert_time.get(code)
        is_cooldown = prev_alert_time is None or trade_timestamp - prev_alert_time >= self.cooldown * 1000

        if volume_change_rate >= self.threshold:
            return_msg = {
                **msg,
                'anomaly_type': 'volume',
                'change_rate': round(volume_change_rate, 4)
            }

            if is_cooldown:
                self.alert_time[code] = trade_timestamp

                return return_msg, True
            
            return return_msg, None
        
        return None, None

class PriceDetector:
    """
    체결가 이상 감지기
    종목별 1분 간격의 윈도우를 큐로 선언
    """
    def __init__(self,
                 window_length = PRICE_WINDOW_LENGTH,
                 threshold = PRICE_THRESHOLD,
                 cooldown = PRICE_COOLDOWN):        
        self.window_length = window_length
        self.threshold = threshold
        self.cooldown = cooldown

        self.windows = {}
        self.alert_time = {}

    def evict(self, window, timestamp):
        """
        새로 들어온 메시지의 timestamp 값을 받아 오래된 메시지 순서대로 확인하여
        1분(window_length)이 지난 경우 제거
        """

        limit = timestamp - self.window_length * 1000

        while window and window[0][0] < limit:
            window.popleft()

    def snapshot(self, code):
        """
        종목 하나의 상태를 복제
        이상 감지 메시지의 전송(Transaction)이 실패한 경우, 스냅샷을 사용하여 복원
        """

        window = self.windows.get(code)

        return (
            [list(item) for item in window] if window is not None else None,
            self.alert_time.get(code)
        )

    def restore(self, code, snapshot):
        window, alert_time = snapshot

        if window is not None:
            self.windows.pop(code, None)
        else:
            self.windows[code] = deque(window)

        if alert_time is not None:
            self.alert_time.pop(code, None)
        else:
            self.alert_time[code] = alert_time

    def update(self, msg):
        """
        이상 감지 수행

        1. Window 업데이트 - 종목별 윈도우에 값을 추가하고 갱신한다.
        2. 현재 체결가가 첫 체결가에서 1% 이상 변동된 경우 및 종목별 cooldown이 지난 경우 이상으로 감지
        3. 이상 감지된 메시지에 이상 정보 및 비율을 추가하여 반환
        """

        code = msg['code']
        trade_timestamp = msg['trade_timestamp']
        trade_price = msg['trade_price']

        window = self.windows.setdefault(code, deque())

        if window and trade_timestamp < window[-1][0]:
            return None, None
        
        self.evict(window, trade_timestamp)

        return_msg = None
        alert = None
        if window:
            _, ref_price = window[0]
            price_change_rate = (trade_price - ref_price) / ref_price * 100

            prev_alert_time = self.alert_time.get(code)
            is_cooldown = prev_alert_time is None or trade_timestamp - prev_alert_time >= self.cooldown * 1000

            if abs(price_change_rate) >= self.threshold:

                if is_cooldown:
                    self.alert_time[code] = trade_timestamp
                    alert = True

                return_msg = {
                    **msg,
                    'anomaly_type': 'price',
                    'change_rate': round(price_change_rate, 4)
                }

        window.append([trade_timestamp, trade_price])

        return return_msg, alert

if __name__ == '__main__':
    detector = PriceDetector()

    cases = []
    for i in range(0, 30, 5):
        cases.append(['BTC 횡보', {'code': 'KRW-BTC', 'trade_timestamp': i * 1000, 'trade_price': 100_000_000 + (i % 3) * 1000}, 0])

    cases.append(['BTC 급등', {'code': 'KRW-BTC', 'trade_timestamp': 40000, 'trade_price': 102_000_000}, 1])
    cases.append(['쿨다운 중 추가 급등', {'code': 'KRW-BTC', 'trade_timestamp': 50000, 'trade_price': 103_000_000}, 0])
    cases.append(['ETH 급락', {'code': 'KRW-ETH', 'trade_timestamp': 0, 'trade_price': 4_000_000}, 0])
    cases.append(['ETH 급락', {'code': 'KRW-ETH', 'trade_timestamp': 30000, 'trade_price': 3_940_000}, 1])
    cases.append(['윈도우 갱신', {'code': 'KRW-XRP', 'trade_timestamp': 0, 'trade_price': 1000}, 0])
    cases.append(['윈도우 갱신', {'code': 'KRW-XRP', 'trade_timestamp': 120000, 'trade_price': 1100}, 0])

    count = 0
    expect_count = 0
    for name, trade, expect in cases:
        alert_msg = detector.update(trade)

        if alert_msg:
            count += 1
            print(name, alert_msg)

        if expect == 1:
            expect_count += 1

    print(f'총 알림 수: {count}. 예상 알림 수: {expect_count}')

    for c, l in detector.windows.items():
        print(c, l)

    detector = VolumeDetector()

    cases = []
    for i in range(0, 65, 5):
        cases.append(['BTC 평소', {'code': 'KRW-BTC',
                                 'trade_timestamp': i * 1000,
                                 'trade_price': 100_000_000,
                                 'trade_volume': 1_000_000 / 100_000_000,
                                 'ask_bid': 'BID'}, 0])
    cases.append(['BTC 대량 체결', {'code': 'KRW-BTC',
                                 'trade_timestamp': 61 * 1000,
                                 'trade_price': 100_000_000,
                                 'trade_volume': 20_000_000 / 100_000_000,
                                 'ask_bid': 'BID'}, 1])
    cases.append(['BTC 쿨다운 중 대량 체결', {'code': 'KRW-BTC',
                                 'trade_timestamp': 70 * 1000,
                                 'trade_price': 100_000_000,
                                 'trade_volume': 40_000_000 / 100_000_000,
                                 'ask_bid': 'BID'}, 0])
    
    for i in range(0, 65, 5):
        cases.append(['ETH 평소', {'code': 'KRW-ETH',
                                 'trade_timestamp': i * 1000,
                                 'trade_price': 100_000_000,
                                 'trade_volume': 1_000_000 / 100_000_000,
                                 'ask_bid': 'BID'}, 0])
    cases.append(['ETH 동일 체결 1', {'code': 'KRW-ETH',
                                 'trade_timestamp': 61 * 1000,
                                 'trade_price': 100_000_000,
                                 'trade_volume': 4_000_000 / 100_000_000,
                                 'ask_bid': 'BID'}, 0])
    cases.append(['ETH 동일 체결 2', {'code': 'KRW-ETH',
                                 'trade_timestamp': 61 * 1000,
                                 'trade_price': 100_000_000,
                                 'trade_volume': 4_000_000 / 100_000_000,
                                 'ask_bid': 'BID'}, 1])
    cases.append(['ETH 동일 체결 3', {'code': 'KRW-ETH',
                                 'trade_timestamp': 61 * 1000,
                                 'trade_price': 100_000_000,
                                 'trade_volume': 4_000_000 / 100_000_000,
                                 'ask_bid': 'BID'}, 0])
    
    for i in range(0, 65, 5):
        cases.append(['XRP 평소', {'code': 'KRW-XRP',
                                 'trade_timestamp': i * 1000,
                                 'trade_price': 100_000_000,
                                 'trade_volume': 1_000_000 / 100_000_000,
                                 'ask_bid': 'BID'}, 0])
    cases.append(['XRP 매수', {'code': 'KRW-XRP',
                                 'trade_timestamp': 61 * 1000,
                                 'trade_price': 100_000_000,
                                 'trade_volume': 4_000_000 / 100_000_000,
                                 'ask_bid': 'BID'}, 0])
    cases.append(['XRP 매도', {'code': 'KRW-XRP',
                                 'trade_timestamp': 61 * 1000,
                                 'trade_price': 100_000_000,
                                 'trade_volume': 4_000_000 / 100_000_000,
                                 'ask_bid': 'ASK'}, 0])
    cases.append(['XRP 매수', {'code': 'KRW-XRP',
                                 'trade_timestamp': 61 * 1000,
                                 'trade_price': 100_000_000,
                                 'trade_volume': 4_000_000 / 100_000_000,
                                 'ask_bid': 'BID'}, 0])
    
    cases.append(['SOL 작은 윈도우', {'code': 'KRW-XRP',
                                 'trade_timestamp': 0 * 1000,
                                 'trade_price': 100_000_000,
                                 'trade_volume': 1_000_000 / 100_000_000,
                                 'ask_bid': 'BID'}, 0])
    cases.append(['SOL 작은 윈도우', {'code': 'KRW-XRP',
                                 'trade_timestamp': 5 * 1000,
                                 'trade_price': 100_000_000,
                                 'trade_volume': 20_000_000 / 100_000_000,
                                 'ask_bid': 'BID'}, 0])

    count = 0
    expect_count = 0
    for name, trade, expect in cases:
        alert_msg = detector.update(trade)

        if alert_msg:
            count += 1
            print(name, alert_msg)

        if expect == 1:
            expect_count += 1

    print(f'총 알림 수: {count}. 예상 알림 수: {expect_count}')

    for c, l in detector.windows.items():
        print(c, l)
