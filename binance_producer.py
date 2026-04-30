import websocket
import json
from kafka import KafkaProducer
from datetime import datetime

# Kafka producer setup
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def on_message(ws, message):
    data = json.loads(message)
    
    trade = {
        "trade_id": data["t"],
        "symbol": data["s"],
        "price": float(data["p"]),
        "quantity": float(data["q"]),
        "trade_time": data["T"],
        "ingested_at": datetime.utcnow().isoformat(),
        "buyer_market_maker": data["m"]
    }
    
    # Send to Kafka topic
    producer.send('crypto_trades', value=trade)
    
    # Print confirmation
    print(f"✅ {trade['symbol']} | Price: {trade['price']} | Qty: {trade['quantity']}")

def on_error(ws, error):
    print(f"Error: {error}")

def on_close(ws, close_status_code, close_msg):
    print("Connection closed")

def on_open(ws):
    print("🚀 Connected to Binance. Streaming live BTC trades...")

# Connect to Binance WebSocket - live BTC/USDT trades, no API key needed
ws = websocket.WebSocketApp(
    "wss://stream.binance.com:9443/ws/btcusdt@trade",
    on_message=on_message,
    on_error=on_error,
    on_close=on_close,
    on_open=on_open
)

ws.run_forever()