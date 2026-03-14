# Pump & Dump Tracker

Real-time crypto pump and dump detection system using Binance and Bybit orderbook/volume data.

## Features
- Dual-exchange confirmation (Binance + Bybit).
- Real-time volume anomaly detection (Z-Score).
- Orderbook imbalance analysis.
- Telegram notifications.
- Simulated trading engine.
- Web dashboard.

## Installation
1. Clone the repository.
2. Copy `config.example.yaml` to `config.yaml` and fill in your credentials.
3. Run the application:
   ```bash
   go run cmd/bot/main.go
   ```

## Configuration
See `config.example.yaml` for configuration details.
