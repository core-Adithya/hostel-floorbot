"""
PESITM Shivamogga — Autonomous Hostel Cleaning-Robot & Smart Room Inspector AI
Production FastAPI + WebSocket + SQLite Backend Server

Run with:
    uvicorn backend_server:app --host 0.0.0.0 --port 8000 --reload
"""

from __future__ import annotations

import asyncio
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
import random
import sqlite3
from typing import Any, Dict, List, Literal, Optional, Set, Tuple

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# Campus & Hardware Constants
# ---------------------------------------------------------------------------
GRID_W = 29
GRID_H = 13

BUILDINGS: Dict[str, Dict[str, str]] = {
    "AB": {"code": "AB", "name": "Autonomous Boys Hostel", "desk": "WARDEN DESK"},
    "AG": {"code": "AG", "name": "Autonomous Girls Hostel", "desk": "MATRON DESK"},
    "VB": {"code": "VB", "name": "VTU Boys Hostel", "desk": "WARDEN DESK"},
    "VG": {"code": "VG", "name": "VTU Girls Hostel", "desk": "MATRON DESK"},
}

ROOM_COLS = [
    {"x_min": 1, "x_max": 6, "door_x": (3, 4)},
    {"x_min": 8, "x_max": 13, "door_x": (10, 11)},
    {"x_min": 15, "x_max": 20, "door_x": (17, 18)},
    {"x_min": 22, "x_max": 27, "door_x": (24, 25)},
]

VALID_DAYS = ("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN")

TIME_SLOTS: Dict[str, Dict[str, Any]] = {
    "S1": {"label": "08:00 AM - 10:00 AM", "name": "Morning Class", "start_min": 480, "end_min": 600},
    "S2": {"label": "10:00 AM - 10:30 AM", "name": "Short Break", "start_min": 600, "end_min": 630},
    "S3": {"label": "10:30 AM - 12:30 PM", "name": "Forenoon Class", "start_min": 630, "end_min": 750},
    "S4": {"label": "12:30 PM - 01:30 PM", "name": "Lunch Break", "start_min": 750, "end_min": 810},
    "S5": {"label": "01:30 PM - 04:30 PM", "name": "Afternoon / Weekly 2 Labs", "start_min": 810, "end_min": 990},
    "S6": {"label": "04:30 PM - 07:00 PM", "name": "Evening Hostel", "start_min": 990, "end_min": 1140},
    "S7": {"label": "07:00 PM - 08:30 PM", "name": "Dinner / Study", "start_min": 1140, "end_min": 1230},
    "S8": {"label": "08:30 PM - 08:00 AM", "name": "Night Hours", "start_min": 1230, "end_min": 480},
}

DB_PATH = Path(__file__).parent / "pesitm_hostel.db"
FRONTEND_PATH = Path(__file__).parent / "index.html"


# ---------------------------------------------------------------------------
# SQLite Persistence Layer
# ---------------------------------------------------------------------------
class AlertStore:
    """Thread-safe SQLite store for room waste alerts and IoT relay events."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.conn = sqlite3.connect(str(db_path), check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self.conn:
            self.conn.execute("PRAGMA journal_mode=WAL;")
            self.conn.execute(
                """
                CREATE TABLE IF NOT EXISTS alerts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT NOT NULL,
                    building TEXT NOT NULL,
                    floor INTEGER NOT NULL,
                    room_code TEXT NOT NULL,
                    alert_type TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    message TEXT NOT NULL,
                    resolved INTEGER NOT NULL DEFAULT 0
                );
                """
            )
            self.conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_alerts_room_active
                ON alerts(building, floor, room_code, resolved);
                """
            )

    def create_alert(
        self,
        building: str,
        floor: int,
        room_code: str,
        alert_type: str,
        severity: str,
        message: str,
    ) -> Dict[str, Any]:
        ts = datetime.now().isoformat(timespec="seconds")
        with self.conn:
            cur = self.conn.execute(
                """
                INSERT INTO alerts (timestamp, building, floor, room_code, alert_type, severity, message, resolved)
                VALUES (?, ?, ?, ?, ?, ?, ?, 0)
                """,
                (ts, building, floor, room_code, alert_type, severity, message),
            )
            alert_id = cur.lastrowid
        return {
            "id": alert_id,
            "timestamp": ts,
            "building": building,
            "floor": floor,
            "room_code": room_code,
            "alert_type": alert_type,
            "severity": severity,
            "message": message,
            "resolved": False,
        }

    def resolve_room_waste_alerts(self, building: str, floor: int, room_code: Optional[str] = None) -> int:
        with self.conn:
            if room_code:
                cur = self.conn.execute(
                    """
                    UPDATE alerts SET resolved = 1
                    WHERE building = ? AND floor = ? AND room_code = ? AND alert_type = 'WASTE_ALERT' AND resolved = 0
                    """,
                    (building, floor, room_code),
                )
            else:
                cur = self.conn.execute(
                    """
                    UPDATE alerts SET resolved = 1
                    WHERE building = ? AND floor = ? AND alert_type = 'WASTE_ALERT' AND resolved = 0
                    """,
                    (building, floor),
                )
            return cur.rowcount

    def list_alerts(self, limit: int = 50, unresolved_only: bool = False) -> List[Dict[str, Any]]:
        sql = "SELECT * FROM alerts"
        params: Tuple[Any, ...] = ()
        if unresolved_only:
            sql += " WHERE resolved = 0"
        sql += " ORDER BY id DESC LIMIT ?"
        params = (limit,)
        rows = self.conn.execute(sql, params).fetchall()
        return [
            {
                "id": r["id"],
                "timestamp": r["timestamp"],
                "building": r["building"],
                "floor": r["floor"],
                "room_code": r["room_code"],
                "alert_type": r["alert_type"],
                "severity": r["severity"],
                "message": r["message"],
                "resolved": bool(r["resolved"]),
            }
            for r in rows
        ]

    def close(self) -> None:
        self.conn.close()


# ---------------------------------------------------------------------------
# PESITM Weekly Timetable Engine (MON-SUN)
# ---------------------------------------------------------------------------
def resolve_slot_from_time(hour: int, minute: int) -> str:
    total_min = hour * 60 + minute
    for slot_id, meta in TIME_SLOTS.items():
        if slot_id == "S8":
            continue
        if meta["start_min"] <= total_min < meta["end_min"]:
            return slot_id
    return "S8"


def evaluate_pesitm_timetable(day: str, slot_id: str) -> Dict[str, Any]:
    day = day.upper()
    if day not in VALID_DAYS:
        raise ValueError(f"Invalid day '{day}'. Expected one of {VALID_DAYS}.")
    if slot_id not in TIME_SLOTS:
        raise ValueError(f"Invalid slot_id '{slot_id}'. Expected one of {tuple(TIME_SLOTS.keys())}.")

    meta = TIME_SLOTS[slot_id]
    if day == "SUN":
        return {
            "day": day,
            "slot_id": slot_id,
            "slot_label": meta["label"],
            "slot_name": "Sunday Holiday",
            "occupied": True,
            "robot_mode": "DOCK_STANDBY",
            "reason": "Sunday Holiday -> Students present all day -> Docked Standby",
        }

    if slot_id in ("S1", "S3", "S7"):
        return {
            "day": day,
            "slot_id": slot_id,
            "slot_label": meta["label"],
            "slot_name": meta["name"],
            "occupied": False,
            "robot_mode": "AUTO_CLEAN",
            "reason": f"{meta['name']} -> Rooms Vacant -> Auto-Clean & Inspect",
        }

    if slot_id == "S5":
        if day in ("MON", "THU"):
            return {
                "day": day,
                "slot_id": slot_id,
                "slot_label": meta["label"],
                "slot_name": meta["name"],
                "occupied": False,
                "robot_mode": "AUTO_CLEAN",
                "reason": f"{day} Full Day + Weekly 2 Labs -> Rooms Vacant -> Auto-Clean & Inspect",
            }
        return {
            "day": day,
            "slot_id": slot_id,
            "slot_label": meta["label"],
            "slot_name": meta["name"],
            "occupied": True,
            "robot_mode": "DOCK_STANDBY",
            "reason": f"{day} Off-Day after 12:30 PM -> Students present -> Dock & Standby",
        }

    if slot_id == "S8":
        return {
            "day": day,
            "slot_id": slot_id,
            "slot_label": meta["label"],
            "slot_name": meta["name"],
            "occupied": True,
            "robot_mode": "SILENT_CHARGING",
            "reason": "Night Hours -> Students present -> Docked Silent Charging",
        }

    return {
        "day": day,
        "slot_id": slot_id,
        "slot_label": meta["label"],
        "slot_name": meta["name"],
        "occupied": True,
        "robot_mode": "DOCK_STANDBY",
        "reason": f"{meta['name']} -> Students present -> Dock & Standby",
    }


# ---------------------------------------------------------------------------
# Silicon Compress 14,000 mAh BMS Engine
# ---------------------------------------------------------------------------
@dataclass
class SiliconCompressBMS:
    capacity_mah: float = 14000.0
    max_capacity_mah: float = 14000.0
    reserve_threshold_mah: float = 2800.0  # 20% autonomous return threshold
    nominal_voltage: float = 21.6          # 6S Silicon-Carbon pack
    max_wh: float = 302.4
    max_runtime_min: int = 240
    charge_rate_mah_per_tick: float = 1400.0  # 3.2C dock recharge rate
    discharge_rate_mah_per_tick: float = 24.0
    voltage: float = 21.6
    current_a: float = -1.85
    anode_temp_c: float = 29.8
    soh_pct: int = 99

    def recalculate(self) -> None:
        soc = max(0.0, min(1.0, self.capacity_mah / self.max_capacity_mah))
        self.voltage = round(18.0 + (21.6 - 18.0) * soc, 2)

    def to_dict(self) -> Dict[str, Any]:
        self.recalculate()
        soc = max(0.0, min(1.0, self.capacity_mah / self.max_capacity_mah))
        return {
            "pack_spec": "Silicon Compress 14,000 mAh (6S 21.6V Si-C)",
            "capacity_mah": round(self.capacity_mah, 1),
            "max_capacity_mah": self.max_capacity_mah,
            "reserve_threshold_mah": self.reserve_threshold_mah,
            "soc_pct": round(soc * 100.0, 1),
            "wh": round(self.max_wh * soc, 1),
            "estimated_runtime_min": round(self.max_runtime_min * soc),
            "voltage": self.voltage,
            "current_a": round(self.current_a, 2),
            "anode_temp_c": round(self.anode_temp_c, 1),
            "soh_pct": self.soh_pct,
            "low_reserve_triggered": self.capacity_mah <= self.reserve_threshold_mah,
        }


# ---------------------------------------------------------------------------
# 29x13 Floor Grid, Rooms & BFS Shortest-Path Navigation
# ---------------------------------------------------------------------------
def build_floor_grid(floor_num: int) -> List[List[int]]:
    """
    Build a 29x13 occupancy grid:
      0 = walkable floor
      1 = wall
      2 = cot / desk / dock / reception desk
    """
    grid = [[0 for _ in range(GRID_W)] for _ in range(GRID_H)]

    for x in range(GRID_W):
        grid[0][x] = 1
        grid[GRID_H - 1][x] = 1
    for z in range(GRID_H):
        grid[z][0] = 1
        grid[z][GRID_W - 1] = 1

    for wx in (7, 14, 21):
        for z in range(1, 5):
            grid[z][wx] = 1
        for z in range(8, 12):
            grid[z][wx] = 1

    for x in range(1, GRID_W - 1):
        grid[4][x] = 1
        grid[8][x] = 1

    for col in ROOM_COLS:
        for dx in col["door_x"]:
            grid[4][dx] = 0
            grid[8][dx] = 0

        # Twin cots and central study desk in north and south rooms
        grid[1][col["x_min"]] = 2
        grid[2][col["x_min"]] = 2
        grid[1][col["x_max"]] = 2
        grid[2][col["x_max"]] = 2
        grid[1][col["x_min"] + 2] = 2
        grid[1][col["x_min"] + 3] = 2

        grid[10][col["x_min"]] = 2
        grid[11][col["x_min"]] = 2
        grid[10][col["x_max"]] = 2
        grid[11][col["x_max"]] = 2
        grid[11][col["x_min"] + 2] = 2
        grid[11][col["x_min"] + 3] = 2

    if floor_num == 0:
        grid[6][1] = 2   # 3.2C Fast Charging Dock pedestal
        grid[6][27] = 2  # Warden / Matron Reception Desk

    return grid


@dataclass
class RoomState:
    id: int
    code: str
    building: str
    floor: int
    is_north: bool
    x_min: int
    x_max: int
    z_min: int
    z_max: int
    default_student_cells: List[Tuple[int, int]]
    walkable_cells: List[Tuple[int, int]]
    active_students: List[Tuple[int, int]] = field(default_factory=list)
    occupied: bool = False
    person_count: int = 0
    light_on: bool = False
    fan_on: bool = False
    waste_flagged: bool = False
    dirt_cells: List[Tuple[int, int]] = field(default_factory=list)

    def set_students(self, coords: List[Tuple[int, int]]) -> None:
        self.active_students = list(coords)
        self.person_count = len(self.active_students)
        self.occupied = self.person_count > 0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "code": self.code,
            "building": self.building,
            "floor": self.floor,
            "occupied": self.occupied,
            "person_count": self.person_count,
            "student_count": self.person_count,
            "student_cells": [{"x": x, "z": z} for x, z in self.active_students],
            "light_on": self.light_on,
            "fan_on": self.fan_on,
            "waste_alert": (not self.occupied) and (self.light_on or self.fan_on),
            "dirt_count": len(self.dirt_cells),
            "dirt_cells": [{"x": x, "z": z} for x, z in self.dirt_cells],
        }


@dataclass
class FloorState:
    building: str
    floor: int
    grid: List[List[int]]
    rooms: List[RoomState]
    custom_obstacles: List[Tuple[int, int]] = field(default_factory=list)


def create_floor_state(building: str, floor_num: int) -> FloorState:
    grid = build_floor_grid(floor_num)
    rooms: List[RoomState] = []
    for idx in range(8):
        is_north = idx < 4
        col = ROOM_COLS[idx % 4]
        z_min, z_max = (1, 3) if is_north else (9, 11)
        code = f"{building}-{floor_num}0{idx + 1}"
        student_cells = (
            [(col["x_min"] + 1, 2), (col["x_max"] - 1, 2)]
            if is_north
            else [(col["x_min"] + 1, 10), (col["x_max"] - 1, 10)]
        )
        walkable_cells: List[Tuple[int, int]] = [
            (x, z)
            for z in range(z_min, z_max + 1)
            for x in range(col["x_min"], col["x_max"] + 1)
            if grid[z][x] == 0
        ]
        dirt_cells = [
            c for c_idx, c in enumerate(walkable_cells) if (c_idx + idx + floor_num) % 2 == 0 or c_idx == 0
        ]
        rooms.append(
            RoomState(
                id=idx,
                code=code,
                building=building,
                floor=floor_num,
                is_north=is_north,
                x_min=col["x_min"],
                x_max=col["x_max"],
                z_min=z_min,
                z_max=z_max,
                default_student_cells=student_cells,
                walkable_cells=walkable_cells,
                dirt_cells=dirt_cells,
            )
        )
    return FloorState(building=building, floor=floor_num, grid=grid, rooms=rooms)


def bfs_shortest_path(
    floor_state: FloorState,
    start: Tuple[int, int],
    goal: Tuple[int, int],
) -> List[Tuple[int, int]]:
    """
    Breadth-First Search shortest path on the 29x13 occupancy grid,
    avoiding walls (1), cots/desks (2), and standing students in occupied rooms.
    """
    if start == goal:
        return []

    blocked_students: Set[Tuple[int, int]] = set()
    for room in floor_state.rooms:
        if room.active_students:
            blocked_students.update(room.active_students)

    queue: deque[Tuple[int, int]] = deque([start])
    parent: Dict[Tuple[int, int], Optional[Tuple[int, int]]] = {start: None}
    grid = floor_state.grid

    while queue:
        cx, cz = queue.popleft()
        if (cx, cz) == goal:
            path: List[Tuple[int, int]] = []
            cur: Optional[Tuple[int, int]] = goal
            while cur is not None and cur != start:
                path.append(cur)
                cur = parent[cur]
            path.reverse()
            return path

        for dx, dz in ((1, 0), (-1, 0), (0, 1), (0, -1)):
            nx, nz = cx + dx, cz + dz
            if not (0 <= nx < GRID_W and 0 <= nz < GRID_H):
                continue
            if grid[nz][nx] != 0:
                continue
            nxt = (nx, nz)
            if nxt in blocked_students and nxt != goal:
                continue
            if nxt not in parent:
                parent[nxt] = (cx, cz)
                queue.append(nxt)

    return []


# ---------------------------------------------------------------------------
# Campus Simulation Engine & WebSocket Manager
# ---------------------------------------------------------------------------
class ConnectionManager:
    def __init__(self) -> None:
        self.active: Set[WebSocket] = set()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self.active.add(ws)

    def disconnect(self, ws: WebSocket) -> None:
        self.active.discard(ws)

    async def broadcast(self, payload: Dict[str, Any]) -> None:
        if not self.active:
            return
        dead: List[WebSocket] = []
        for ws in list(self.active):
            try:
                await ws.send_json(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


class CampusSimulation:
    def __init__(self, alert_store: AlertStore) -> None:
        self.alert_store = alert_store
        self.ws_manager = ConnectionManager()
        self.floors: Dict[Tuple[str, int], FloorState] = {
            (b, f): create_floor_state(b, f)
            for b in BUILDINGS
            for f in range(4)
        }
        self.bms = SiliconCompressBMS()
        self.active_building = "AB"
        self.active_floor = 0
        self.students: Dict[Tuple[str, int], List[Tuple[int, int]]] = {
            (b, f): [] for b in BUILDINGS for f in range(4)
        }

        # Timetable starts on Monday Morning Class (vacant -> auto-clean)
        self.timetable = evaluate_pesitm_timetable("MON", "S1")

        # Robot state
        self.robot_building = "AB"
        self.robot_floor = 0
        self.robot_gx = 2
        self.robot_gz = 6
        self.robot_state = "PATROLLING"
        self.robot_target_room = "AB-001"
        self.robot_path: List[Tuple[int, int]] = []
        self.dock_pos = (2, 6)
        self.lift_pos = (14, 6)
        self.cleaned_total = 0

        self.apply_timetable(self.timetable["day"], self.timetable["slot_id"], log_event=False)

    def get_floor(self, building: str, floor: int) -> FloorState:
        b = building.upper()
        if b not in BUILDINGS or floor not in (0, 1, 2, 3):
            raise HTTPException(status_code=404, detail=f"Invalid building/floor: {building}/{floor}")
        return self.floors[(b, floor)]

    def find_room_by_code(self, room_code: str) -> RoomState:
        code_up = room_code.strip().upper()
        for floor_state in self.floors.values():
            for room in floor_state.rooms:
                if room.code.upper() == code_up:
                    return room
        raise HTTPException(status_code=404, detail=f"Room '{room_code}' not found across PESITM hostels.")

    def sync_students_coords(self) -> None:
        for key, floor_state in self.floors.items():
            coords: List[Tuple[int, int]] = []
            for room in floor_state.rooms:
                coords.extend(room.active_students)
            self.students[key] = coords

    def inspect_room_waste(self, room: RoomState) -> Optional[Dict[str, Any]]:
        """Cross-check PIR/LiDAR occupancy against light_on and fan_on relay states."""
        is_waste = (not room.occupied) and (room.light_on or room.fan_on)
        if is_waste and not room.waste_flagged:
            room.waste_flagged = True
            items = []
            if room.light_on:
                items.append("LED Tube Light")
            if room.fan_on:
                items.append("Ceiling Fan")
            msg = (
                f"Empty Room Waste ({room.code}): 0 students detected, "
                f"{' & '.join(items)} still ON!"
            )
            return self.alert_store.create_alert(
                building=room.building,
                floor=room.floor,
                room_code=room.code,
                alert_type="WASTE_ALERT",
                severity="WARNING",
                message=msg,
            )
        if not is_waste and room.waste_flagged:
            room.waste_flagged = False
            self.alert_store.resolve_room_waste_alerts(room.building, room.floor, room.code)
        return None

    def inspect_all_rooms(self) -> List[Dict[str, Any]]:
        """Re-evaluate all 128 rooms to trigger or auto-resolve empty-room waste alerts."""
        alerts: List[Dict[str, Any]] = []
        for floor_state in self.floors.values():
            for room in floor_state.rooms:
                alert = self.inspect_room_waste(room)
                if alert:
                    alerts.append(alert)
        return alerts

    def apply_timetable(self, day: str, slot_id: str, log_event: bool = True) -> Dict[str, Any]:
        self.timetable = evaluate_pesitm_timetable(day, slot_id)
        occupied = bool(self.timetable["occupied"])

        for floor_state in self.floors.values():
            for room in floor_state.rooms:
                room.set_students(room.default_student_cells if occupied else [])
                if occupied and slot_id != "S8":
                    if room.id % 3 == 0:
                        room.light_on = True
                    if room.id % 2 == 0:
                        room.fan_on = True
        self.sync_students_coords()
        self.inspect_all_rooms()

        if occupied and self.robot_state not in ("CHARGING_3.2C", "RETURN_TO_DOCK"):
            self.robot_state = "RETURN_TO_DOCK"
            self.robot_path = []
        elif not occupied and self.robot_state == "DOCKED_STANDBY":
            if self.bms.capacity_mah > self.bms.reserve_threshold_mah:
                self.robot_state = "PATROLLING"

        if log_event:
            self.alert_store.create_alert(
                building=self.robot_building,
                floor=self.robot_floor,
                room_code="CAMPUS",
                alert_type="TIMETABLE_SYNC",
                severity="INFO",
                message=f"Timetable {day} {slot_id}: {self.timetable['reason']}",
            )
        return self.timetable

    def step(self) -> List[Dict[str, Any]]:
        """Execute one autonomous navigation, BMS, and inspection step."""
        new_alerts: List[Dict[str, Any]] = []
        bot_floor = self.get_floor(self.robot_building, self.robot_floor)

        # 1. Autonomous 20% Reserve Docking Rule (<= 2,800 mAh)
        if (
            self.bms.capacity_mah <= self.bms.reserve_threshold_mah
            and self.robot_state not in ("RETURN_TO_DOCK", "CHARGING_3.2C")
        ):
            self.robot_state = "RETURN_TO_DOCK"
            self.robot_target_room = f"{self.robot_building}-DOCK"
            self.robot_path = []
            new_alerts.append(
                self.alert_store.create_alert(
                    building=self.robot_building,
                    floor=self.robot_floor,
                    room_code=self.robot_target_room,
                    alert_type="LOW_BATTERY_RETURN",
                    severity="CRITICAL",
                    message=(
                        f"Battery <= 2,800 mAh (20% reserve) on {self.robot_building}-F{self.robot_floor}. "
                        "Interrupting patrol -> Returning to 3.2C Dock."
                    ),
                )
            )

        # 2. Charging at 3.2C Dock (+1,400 mAh/tick)
        if self.robot_state == "CHARGING_3.2C":
            self.bms.current_a = 44.8
            self.bms.anode_temp_c = min(34.2, round(self.bms.anode_temp_c + 0.2, 1))
            self.bms.capacity_mah = min(
                self.bms.max_capacity_mah,
                self.bms.capacity_mah + self.bms.charge_rate_mah_per_tick,
            )
            if self.bms.capacity_mah >= self.bms.max_capacity_mah:
                self.bms.capacity_mah = self.bms.max_capacity_mah
                self.bms.current_a = 0.0
                self.robot_state = "DOCKED_STANDBY" if self.timetable["occupied"] else "PATROLLING"
                new_alerts.append(
                    self.alert_store.create_alert(
                        building=self.robot_building,
                        floor=0,
                        room_code=f"{self.robot_building}-DOCK",
                        alert_type="CHARGE_COMPLETE",
                        severity="INFO",
                        message="3.2C Fast Charge complete (14,000 mAh / 100% SoC).",
                    )
                )
            return new_alerts

        # 3. Docked Standby when students are present
        if self.robot_state == "DOCKED_STANDBY":
            self.bms.current_a = 0.0
            self.bms.anode_temp_c = max(29.4, round(self.bms.anode_temp_c - 0.1, 1))
            if self.timetable["slot_id"] == "S8" and self.bms.capacity_mah < self.bms.max_capacity_mah:
                self.bms.capacity_mah = min(self.bms.max_capacity_mah, self.bms.capacity_mah + 350.0)
                self.bms.current_a = 12.4
            return new_alerts

        # 4. Active patrol / return discharge
        self.bms.current_a = -1.85
        self.bms.anode_temp_c = min(32.8, max(29.4, round(self.bms.anode_temp_c + 0.03, 2)))
        self.bms.capacity_mah = max(0.0, self.bms.capacity_mah - self.bms.discharge_rate_mah_per_tick)

        # 5. Return to Ground Floor Dock
        if self.robot_state == "RETURN_TO_DOCK":
            if self.robot_floor != 0:
                if (self.robot_gx, self.robot_gz) == self.lift_pos:
                    self.robot_floor = 0
                    self.robot_path = []
                    bot_floor = self.get_floor(self.robot_building, 0)
                elif not self.robot_path:
                    self.robot_path = bfs_shortest_path(bot_floor, (self.robot_gx, self.robot_gz), self.lift_pos)
            else:
                if (self.robot_gx, self.robot_gz) == self.dock_pos:
                    self.robot_path = []
                    if self.bms.capacity_mah < self.bms.max_capacity_mah and (
                        self.bms.capacity_mah <= self.bms.reserve_threshold_mah or not self.timetable["occupied"]
                    ):
                        self.robot_state = "CHARGING_3.2C"
                    else:
                        self.robot_state = "DOCKED_STANDBY" if self.timetable["occupied"] else "PATROLLING"
                    return new_alerts
                if not self.robot_path:
                    self.robot_path = bfs_shortest_path(bot_floor, (self.robot_gx, self.robot_gz), self.dock_pos)

        # 6. Patrol & Clean nearest vacant dirty cell
        if self.robot_state in ("PATROLLING", "CLEANING") and not self.robot_path:
            best_cell: Optional[Tuple[int, int]] = None
            best_room: Optional[RoomState] = None
            best_dist = 10**9

            for room in bot_floor.rooms:
                if room.occupied:
                    continue
                for dx, dz in room.dirt_cells:
                    dist = abs(dx - self.robot_gx) + abs(dz - self.robot_gz)
                    if dist < best_dist:
                        best_dist = dist
                        best_cell = (dx, dz)
                        best_room = room

            if best_cell and best_room:
                self.robot_state = "CLEANING"
                self.robot_target_room = best_room.code
                self.robot_path = bfs_shortest_path(bot_floor, (self.robot_gx, self.robot_gz), best_cell)
            else:
                # Floor clean -> switch to active viewed floor or next floor in building
                next_floor_num = (self.robot_floor + 1) % 4
                next_floor = self.get_floor(self.robot_building, next_floor_num)
                if any(r.dirt_cells for r in next_floor.rooms):
                    if (self.robot_gx, self.robot_gz) == self.lift_pos:
                        self.robot_floor = next_floor_num
                        self.robot_target_room = f"{self.robot_building}-F{next_floor_num}"
                    else:
                        self.robot_target_room = f"LIFT -> F{next_floor_num}"
                        self.robot_path = bfs_shortest_path(bot_floor, (self.robot_gx, self.robot_gz), self.lift_pos)
                else:
                    self.robot_state = "PATROLLING"
                    corridor_goal = (24, 6) if self.robot_gx < 14 else (4, 6)
                    self.robot_target_room = "CORRIDOR"
                    self.robot_path = bfs_shortest_path(bot_floor, (self.robot_gx, self.robot_gz), corridor_goal)

        # 7. Move 1 cell along BFS path (re-routing/yielding if a student or obstacle appeared) and clean + inspect
        if self.robot_path:
            cur_floor = self.get_floor(self.robot_building, self.robot_floor)
            floor_students = set(self.students.get((self.robot_building, self.robot_floor), []))
            nx, nz = self.robot_path[0]
            if cur_floor.grid[nz][nx] != 0 or (nx, nz) in floor_students:
                # Dynamic obstacle or person detected ahead -> recompute BFS around them
                goal = self.robot_path[-1]
                self.robot_path = bfs_shortest_path(cur_floor, (self.robot_gx, self.robot_gz), goal)
                if self.robot_path:
                    nx, nz = self.robot_path[0]
                    if (nx, nz) in floor_students or cur_floor.grid[nz][nx] != 0:
                        return new_alerts
                else:
                    return new_alerts

            nx, nz = self.robot_path.pop(0)
            self.robot_gx, self.robot_gz = nx, nz
            for room in cur_floor.rooms:
                if (nx, nz) in room.dirt_cells:
                    room.dirt_cells.remove((nx, nz))
                    self.cleaned_total += 1
                    alert = self.inspect_room_waste(room)
                    if alert:
                        new_alerts.append(alert)

        return new_alerts

    def snapshot(self) -> Dict[str, Any]:
        active_floor_state = self.get_floor(self.active_building, self.active_floor)
        return {
            "timestamp": datetime.now().isoformat(timespec="seconds"),
            "campus": "PESITM Shivamogga",
            "active_building": self.active_building,
            "active_floor": self.active_floor,
            "bms": self.bms.to_dict(),
            "timetable": self.timetable,
            "robot": {
                "building": self.robot_building,
                "floor": self.robot_floor,
                "gx": self.robot_gx,
                "gz": self.robot_gz,
                "state": self.robot_state,
                "target_room": self.robot_target_room,
                "path": [{"x": x, "z": z} for x, z in self.robot_path],
                "cleaned_total": self.cleaned_total,
            },
            "students": [
                {"x": x, "z": z}
                for x, z in self.students.get((self.active_building, self.active_floor), [])
            ],
            "custom_obstacles": [{"x": x, "z": z} for x, z in active_floor_state.custom_obstacles],
            "active_floor_rooms": [r.to_dict() for r in active_floor_state.rooms],
            "alerts": self.alert_store.list_alerts(limit=25),
        }


# ---------------------------------------------------------------------------
# FastAPI Lifespan & App Setup
# ---------------------------------------------------------------------------
alert_store = AlertStore(DB_PATH)
sim = CampusSimulation(alert_store)


async def autonomous_patrol_loop() -> None:
    """Background asyncio patrol loop streaming live telemetry via WebSocket."""
    while True:
        try:
            new_alerts = sim.step()
            payload = sim.snapshot()
            if new_alerts:
                payload["new_alerts"] = new_alerts
            await sim.ws_manager.broadcast(payload)
        except Exception as exc:
            print(f"[PatrolLoopError] {exc}")
        await asyncio.sleep(0.45)


@asynccontextmanager
async def lifespan(_: FastAPI):
    task = asyncio.create_task(autonomous_patrol_loop())
    try:
        yield
    finally:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        alert_store.close()


app = FastAPI(
    title="PESITM Shivamogga Autonomous Hostel Cleaning-Robot & Smart Room Inspector API",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------------------
# Pydantic Request Schemas
# ---------------------------------------------------------------------------
class ToggleApplianceRequest(BaseModel):
    appliance: Literal["light", "fan"]
    value: Optional[bool] = None


class TimetableUpdateRequest(BaseModel):
    day: str = Field(..., description="MON..SUN")
    slot_id: Optional[str] = Field(None, description="S1..S8")
    time_hhmm: Optional[str] = Field(None, description="Optional 24h HH:MM e.g. '15:00'")


class ActiveViewRequest(BaseModel):
    building: str
    floor: int = Field(..., ge=0, le=3)


class PersonActionRequest(BaseModel):
    action: Literal["add", "remove", "toggle"]
    gx: Optional[int] = Field(None, ge=0, lt=GRID_W)
    gz: Optional[int] = Field(None, ge=0, lt=GRID_H)


class TileToolRequest(BaseModel):
    tool: Literal["add_dirt", "toggle_obstacle"]
    gx: int = Field(..., ge=0, lt=GRID_W)
    gz: int = Field(..., ge=0, lt=GRID_H)


# ---------------------------------------------------------------------------
# REST Endpoints & WebSocket Telemetry
# ---------------------------------------------------------------------------
@app.get("/")
async def serve_frontend():
    if FRONTEND_PATH.exists():
        return FileResponse(str(FRONTEND_PATH))
    return JSONResponse({"status": "ok", "message": "PESITM Hostel AI Robot Backend Running"})


@app.get("/health")
async def health_check() -> Dict[str, Any]:
    return {
        "status": "healthy",
        "buildings": list(BUILDINGS.keys()),
        "floors_total": len(sim.floors),
        "bms_capacity_mah": sim.bms.capacity_mah,
        "robot_state": sim.robot_state,
    }


@app.get("/api/state")
async def get_full_state() -> Dict[str, Any]:
    return sim.snapshot()


@app.get("/api/alerts")
async def get_alerts(limit: int = 50, unresolved_only: bool = False) -> Dict[str, Any]:
    return {"alerts": alert_store.list_alerts(limit=limit, unresolved_only=unresolved_only)}


@app.post("/api/active-view")
async def set_active_view(req: ActiveViewRequest) -> Dict[str, Any]:
    b = req.building.upper()
    sim.get_floor(b, req.floor)
    sim.active_building = b
    sim.active_floor = req.floor
    payload = sim.snapshot()
    await sim.ws_manager.broadcast(payload)
    return payload


@app.post("/api/timetable")
async def update_timetable(req: TimetableUpdateRequest) -> Dict[str, Any]:
    slot_id = req.slot_id
    if slot_id is None and req.time_hhmm:
        try:
            hh, mm = map(int, req.time_hhmm.split(":"))
            slot_id = resolve_slot_from_time(hh, mm)
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"Invalid time_hhmm '{req.time_hhmm}': {exc}") from exc
    if slot_id is None:
        raise HTTPException(status_code=400, detail="Provide either slot_id (S1..S8) or time_hhmm (HH:MM).")

    try:
        res = sim.apply_timetable(req.day, slot_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    payload = sim.snapshot()
    await sim.ws_manager.broadcast(payload)
    return {"timetable": res, "state": payload}


@app.post("/api/rooms/{building}/{floor}/{room_code}/toggle")
async def toggle_room_appliance(
    building: str,
    floor: int,
    room_code: str,
    req: ToggleApplianceRequest,
) -> Dict[str, Any]:
    floor_state = sim.get_floor(building, floor)
    target = next((r for r in floor_state.rooms if r.code.upper() == room_code.upper()), None)
    if target is None:
        raise HTTPException(status_code=404, detail=f"Room '{room_code}' not found on {building} floor {floor}.")

    if req.appliance == "light":
        target.light_on = (not target.light_on) if req.value is None else req.value
    else:
        target.fan_on = (not target.fan_on) if req.value is None else req.value

    alert = sim.inspect_room_waste(target)
    payload = sim.snapshot()
    if alert:
        payload["new_alerts"] = [alert]
    await sim.ws_manager.broadcast(payload)
    return {"room": target.to_dict(), "alert_generated": alert}


@app.post("/api/rooms/{building}/{floor}/auto-shutoff")
async def auto_shutoff_empty_rooms(building: str, floor: int) -> Dict[str, Any]:
    floor_state = sim.get_floor(building, floor)
    shut_rooms: List[str] = []
    for room in floor_state.rooms:
        if not room.occupied and (room.light_on or room.fan_on):
            room.light_on = False
            room.fan_on = False
            room.waste_flagged = False
            shut_rooms.append(room.code)

    alert_store.resolve_room_waste_alerts(floor_state.building, floor_state.floor)
    if shut_rooms:
        alert_store.create_alert(
            building=floor_state.building,
            floor=floor_state.floor,
            room_code=",".join(shut_rooms),
            alert_type="RELAY_AUTO_OFF",
            severity="INFO",
            message=f"IoT Relay Auto-Off cut wasted power in {len(shut_rooms)} vacant room(s): {', '.join(shut_rooms)}.",
        )

    payload = sim.snapshot()
    await sim.ws_manager.broadcast(payload)
    return {"shutoff_count": len(shut_rooms), "rooms": shut_rooms}


@app.post("/api/rooms/{room_code}/person")
async def update_room_person(room_code: str, req: PersonActionRequest) -> Dict[str, Any]:
    """
    Add, remove, or toggle a student in a specific hostel room, update dynamic
    BFS collision coordinates, re-run inspect_all_rooms(), and broadcast via WS.
    """
    room = sim.find_room_by_code(room_code)
    floor_state = sim.get_floor(room.building, room.floor)
    current = list(room.active_students)

    clicked_coord: Optional[Tuple[int, int]] = None
    if req.gx is not None and req.gz is not None:
        clicked_coord = (req.gx, req.gz)
        if floor_state.grid[req.gz][req.gx] != 0:
            raise HTTPException(status_code=400, detail="Clicked tile is not walkable.")

    if req.action == "add":
        if clicked_coord is not None:
            if clicked_coord not in current:
                current.append(clicked_coord)
        else:
            available = [c for c in room.default_student_cells if c not in current]
            if not available:
                available = [c for c in room.walkable_cells if c not in current]
            if available and len(current) < 2:
                current.append(available[0])
    elif req.action == "remove":
        if clicked_coord is not None and clicked_coord in current:
            current.remove(clicked_coord)
        elif current:
            current.pop()
    elif req.action == "toggle":
        if clicked_coord is not None:
            if clicked_coord in current:
                current.remove(clicked_coord)
            else:
                current.append(clicked_coord)
        else:
            if current:
                current.clear()
            else:
                current.append(room.default_student_cells[0])

    room.set_students(current)
    sim.sync_students_coords()

    # Re-evaluate BFS if the robot's path crosses a newly added student
    if (
        sim.robot_building == room.building
        and sim.robot_floor == room.floor
        and sim.robot_path
        and any(cell in room.active_students for cell in sim.robot_path)
    ):
        sim.robot_path = []

    new_alerts = sim.inspect_all_rooms()
    if room.occupied:
        alert_store.create_alert(
            building=room.building,
            floor=room.floor,
            room_code=room.code,
            alert_type="OCCUPANCY_UPDATE",
            severity="INFO",
            message=f"Person Inside ({room.code}): {room.person_count}/2 student(s) detected. Robot yields / steers around.",
        )

    payload = sim.snapshot()
    if new_alerts:
        payload["new_alerts"] = new_alerts
    await sim.ws_manager.broadcast(payload)
    return {
        "room": room.to_dict(),
        "students": payload["students"],
        "new_alerts": new_alerts,
        "state": payload,
    }


@app.post("/api/rooms/{building}/{floor}/tile-tool")
async def apply_tile_tool(building: str, floor: int, req: TileToolRequest) -> Dict[str, Any]:
    floor_state = sim.get_floor(building, floor)
    coord = (req.gx, req.gz)
    if req.tool == "add_dirt":
        if floor_state.grid[req.gz][req.gx] != 0:
            raise HTTPException(status_code=400, detail="Dirt can only be placed on walkable floor tiles.")
        for room in floor_state.rooms:
            if room.x_min <= req.gx <= room.x_max and room.z_min <= req.gz <= room.z_max:
                if coord not in room.dirt_cells:
                    room.dirt_cells.append(coord)
                break
    elif req.tool == "toggle_obstacle":
        if coord in floor_state.custom_obstacles:
            floor_state.custom_obstacles.remove(coord)
            floor_state.grid[req.gz][req.gx] = 0
        else:
            if floor_state.grid[req.gz][req.gx] != 0:
                raise HTTPException(status_code=400, detail="Tile is already blocked.")
            floor_state.custom_obstacles.append(coord)
            floor_state.grid[req.gz][req.gx] = 2
            sim.robot_path = []

    payload = sim.snapshot()
    await sim.ws_manager.broadcast(payload)
    return payload


@app.post("/api/rooms/{building}/{floor}/simulate-waste")
async def simulate_floor_waste(building: str, floor: int) -> Dict[str, Any]:
    floor_state = sim.get_floor(building, floor)
    vacant = [r for r in floor_state.rooms if not r.occupied]
    if not vacant:
        raise HTTPException(status_code=409, detail="All rooms on this floor are currently occupied.")
    room = random.choice(vacant)
    room.light_on = True
    room.fan_on = True
    room.waste_flagged = False
    alert = sim.inspect_room_waste(room)
    payload = sim.snapshot()
    if alert:
        payload["new_alerts"] = [alert]
    await sim.ws_manager.broadcast(payload)
    return {"room": room.to_dict(), "alert": alert}


@app.post("/api/robot/test-reserve")
async def trigger_reserve_return() -> Dict[str, Any]:
    sim.bms.capacity_mah = sim.bms.reserve_threshold_mah
    sim.bms.recalculate()
    alerts = sim.step()
    payload = sim.snapshot()
    if alerts:
        payload["new_alerts"] = alerts
    await sim.ws_manager.broadcast(payload)
    return payload


@app.post("/api/robot/instant-charge")
async def trigger_instant_charge() -> Dict[str, Any]:
    sim.bms.capacity_mah = sim.bms.max_capacity_mah
    sim.bms.current_a = 0.0
    sim.bms.anode_temp_c = 29.8
    sim.bms.recalculate()
    if not sim.timetable["occupied"]:
        sim.robot_state = "PATROLLING"
    alert_store.create_alert(
        building=sim.robot_building,
        floor=sim.robot_floor,
        room_code=f"{sim.robot_building}-DOCK",
        alert_type="INSTANT_CHARGE",
        severity="INFO",
        message="Instant 100% Charge applied (14,000 mAh / 302.4 Wh).",
    )
    payload = sim.snapshot()
    await sim.ws_manager.broadcast(payload)
    return payload


@app.websocket("/ws/telemetry")
async def websocket_telemetry(ws: WebSocket) -> None:
    await sim.ws_manager.connect(ws)
    try:
        await ws.send_json(sim.snapshot())
        while True:
            # Keep socket alive and accept optional ping/control messages
            _ = await ws.receive_text()
    except WebSocketDisconnect:
        sim.ws_manager.disconnect(ws)
    except Exception:
        sim.ws_manager.disconnect(ws)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("backend_server:app", host="0.0.0.0", port=8000, reload=False)
