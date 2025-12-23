# pip install websockets
import asyncio, json, websockets, sqlite3, os

WS_URL = "wss://api.upbit.com/websocket/v1"
DB_PATH = "/data/scpark/bitsweet/candles.db"
MARKET = "KRW-BTC"
INTERVAL = "1m"  # 식별용 문자열

# ---------- SQLite helpers ----------
def open_db(db_path=DB_PATH):
    need_init = not os.path.exists(db_path)
    conn = sqlite3.connect(db_path, isolation_level=None)  # autocommit
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    if need_init:
        conn.execute("""
        CREATE TABLE IF NOT EXISTS candles (
            market TEXT NOT NULL,
            interval TEXT NOT NULL,
            start_utc TEXT NOT NULL,               -- 'YYYY-MM-DDTHH:MM:SS'
            open REAL, high REAL, low REAL, close REAL,
            volume REAL,                           -- candle_acc_trade_volume
            value REAL,                            -- candle_acc_trade_price
            last_tick_ms INTEGER,
            is_final INTEGER DEFAULT 0,
            PRIMARY KEY (market, interval, start_utc)
        );
        """)
    return conn

def upsert_candle(conn, start_utc, o,h,l,c, v, val, tms, is_final):
    conn.execute("""
    INSERT INTO candles (market, interval, start_utc, open, high, low, close, volume, value, last_tick_ms, is_final)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(market, interval, start_utc) DO UPDATE SET
        open=excluded.open,
        high=excluded.high,
        low=excluded.low,
        close=excluded.close,
        volume=excluded.volume,
        value=excluded.value,
        last_tick_ms=excluded.last_tick_ms,
        is_final=excluded.is_final;
    """, (MARKET, INTERVAL, start_utc, o,h,l,c, v, val, tms, int(is_final)))

def finalize_prev(conn, prev_start_utc):
    # 진행 중(0)으로 남아있다면 1로 바꿔 확정
    conn.execute("""
    UPDATE candles
       SET is_final=1
     WHERE market=? AND interval=? AND start_utc=? AND is_final=0;
    """, (MARKET, INTERVAL, prev_start_utc))

# ---------- WebSocket stream ----------
async def stream_btc_1m():
    conn = open_db()
    subscribe = [
        {"ticket": "py"},
        {"type": "candle.1m", "codes": [MARKET]},
        {"format": "DEFAULT"}
    ]

    current_bucket = None  # 현재 처리 중인 분의 start_utc

    while True:
        try:
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=20) as ws:
                await ws.send(json.dumps(subscribe))
                print("subscribed:", MARKET, "candle.1m")

                while True:
                    d = json.loads(await ws.recv())
                    if d.get("code") != MARKET:
                        continue
                    start_utc = d.get("candle_date_time_utc")
                    if not start_utc:
                        continue

                    # 값 파싱
                    o = d.get("opening_price")
                    h = d.get("high_price")
                    l = d.get("low_price")
                    c = d.get("trade_price")
                    v = d.get("candle_acc_trade_volume")
                    val = d.get("candle_acc_trade_price")
                    tms = d.get("timestamp")
                    stype = d.get("stream_type", "REALTIME")

                    # 분 전환 감지: 새 버킷이 시작되면 직전 버킷 확정
                    if current_bucket is None:
                        current_bucket = start_utc
                    elif start_utc != current_bucket:
                        # 직전 분 확정 저장
                        finalize_prev(conn, current_bucket)
                        current_bucket = start_utc

                    # 진행 중 분은 항상 업서트(덮어쓰기). 확정은 전환 시점에 처리.
                    upsert_candle(conn, start_utc, o,h,l,c, v, val, tms, is_final=False)

                    # (원하면 로그)
                    print(f"[{stype}] {start_utc} O:{o} H:{h} L:{l} C:{c} V:{v}")

        except Exception as e:
            print("reconnect in 3s...", e)
            await asyncio.sleep(3)

if __name__ == "__main__":
    asyncio.run(stream_btc_1m())