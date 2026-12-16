# PESITM Shivamogga — Autonomous Hostel Cleaning-Robot & Smart Room Inspector AI

Single-file interactive 3D WebGL simulation (`index.html`, Three.js r128) paired with a production-ready FastAPI + WebSocket + SQLite backend (`backend_server.py`).

## Files
- `index.html`: Self-contained single-file 3D WebGL application (works standalone in any modern browser, or live-synced with `backend_server.py`).
- `backend_server.py`: FastAPI + WebSocket + SQLite backend server (`ws://localhost:8000/ws/telemetry`).
- `requirements.txt`: Python dependencies.

## Quick Start

### 1. Standalone 3D WebGL App
Open `index.html` directly in Chrome, Edge, or Firefox (or serve via any static server).

### 2. Run with FastAPI + WebSocket + SQLite Backend
```bash
pip install -r requirements.txt
uvicorn backend_server:app --host 0.0.0.0 --port 8000
```
Then open `http://localhost:8000/` in your browser and click **Mode: Standalone** in the top header to switch to **Mode: FastAPI Live**.

## Key REST & WebSocket Endpoints
- `GET /api/state` — Full 16-floor campus, BMS, timetable, and robot snapshot
- `GET /api/alerts` — Persistent SQLite alert history
- `POST /api/rooms/{building}/{floor}/{room_code}/toggle` — Toggle room `light` or `fan`
- `POST /api/rooms/{building}/{floor}/auto-shutoff` — Relay auto-off all wasted empty rooms on a floor
- `POST /api/timetable` — Switch active day (`MON`–`SUN`) and slot (`S1`–`S8` or `time_hhmm`)
- `POST /api/robot/test-reserve` — Force 20% reserve (`2,800 mAh`) autonomous dock return
- `POST /api/robot/instant-charge` — Recharge pack to `14,000 mAh` (100%)
- `WS /ws/telemetry` — Real-time telemetry stream
