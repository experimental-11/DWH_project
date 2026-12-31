"""Streaming simulation for the IoT sensor file (07): new temperature / humidity readings.

The sensor file has two kinds of loggers:
  * 24 WAREHOUSE loggers, one per storage zone (6 warehouses x 2 ambient + 2 cold zones),
    one reading every 3 hours;
  * one GPS logger per SHIPMENT (device IOT-TRN-nnnnnnn; a new shipment gets the next free number),
    one reading every 30 or 60 minutes (it differs per logger: about 85% of the historical truck loggers read
    every 30 minutes), from the dispatch date for the shipment's transit hours, moving from the plant to the
    warehouse. A shipment that already has readings keeps its logger's interval; a new shipment copies the
    interval of a random historical shipment with the same transport mode and cold-chain flag.

Every tick of DAG 04 moves a SENSOR CLOCK forward by STREAM_SIM["hours_per_tick"] hours (starting
after the newest reading in the file) and creates the readings of that window. The clock never runs past
the END OF THE BATCH DATA (the last day in the warehouse file 04, i.e. the newest month made by DAG 01 / 06),
nor past the real current time: sensors only report on days on which the warehouses and trucks exist in
the data. When the clock has reached that day, a tick creates nothing and waits for the next batch month.
Readings created in a window:
  * warehouse loggers: every 3-hour reading in the window;
  * shipment loggers: every hourly reading in the window for shipments on the road (taken from the
    delivery file 03, so new shipments made by DAG 01 automatically get their own logger);
  * shipments whose trip is already behind the sensor clock but have no readings yet (for example
    a month generated later by DAG 01) are uploaded in full as LATE ARRIVALS (LateArrivalFlag = Y),
    as real loggers do when they are read out at the warehouse.
Values (temperature, humidity, door, shock, signal, latency, quality) are copied from a random
historical reading of the same logger (warehouse) or of a logger with the same temperature range
(shipments), so excursions happen about as often as in the history. Breach flags and the alert
level are RE-CALCULATED from the copied values with the rules found in the history:
  temperature outside min-max -> temperature breach; humidity above max -> humidity breach;
  shock >= 2.5 g -> threshold breach; Critical if >= 3 C outside the range or shock >= 3.5 g,
  Warning for any other breach, otherwise Normal.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

from config import SOURCE_DIR, STREAM_SIM

DLV = "03_manufacturer_delivery_data"
WH = "04_warehouse_data"
FMT = "%Y-%m-%dT%H:%M:%SZ"


def _num(s):
    return pd.to_numeric(s, errors="coerce")


def _flags(df: pd.DataFrame) -> pd.DataFrame:
    """Re-calculate breach flags and alert level from the reading values."""
    t, lo, hi = _num(df.TemperatureC), _num(df.StorageMinTempC), _num(df.StorageMaxTempC)
    h, hmax, shock = _num(df.RelativeHumidityPct), _num(df.MaxHumidityPct), _num(df.ShockG)
    dev = np.maximum(lo - t, t - hi)
    tb, hb, sb = dev > 0, h > hmax, shock >= 2.5
    yn = lambda b: np.where(b, "Y", "N")
    df["TemperatureBreachFlag"], df["HumidityBreachFlag"] = yn(tb), yn(hb)
    df["ThresholdBreachFlag"] = yn(tb | hb | sb)
    df["AlertSeverity"] = np.select([(dev >= 3) | (shock >= 3.5), tb | hb | sb], ["Critical", "Warning"], "Normal")
    return df


def _values(pool: pd.DataFrame, n: int, rng) -> pd.DataFrame:
    cols = ["TemperatureC", "RelativeHumidityPct", "DoorOpenFlag", "ShockG", "SignalStrengthDbm",
            "ReadingQuality", "DataLatencySeconds", "LateArrivalFlag"]
    return pool[cols].iloc[rng.integers(0, len(pool), n)].reset_index(drop=True)


def batch_end() -> pd.Timestamp | None:
    """Last moment of the newest day in the warehouse file (end of the batch data), UTC."""
    path = SOURCE_DIR / f"{WH}.csv"
    if not path.exists():
        return None
    days = pd.to_datetime(pd.read_csv(path, usecols=["SnapshotDate"], dtype=str).SnapshotDate,
                          errors="coerce", utc=True)
    last = days.max()
    return None if pd.isna(last) else last.normalize() + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)


def simulate_stream(df: pd.DataFrame, rng, scale: float = 1.0):
    df = df.copy()
    df["_ts"] = pd.to_datetime(df.EventTimestampUTC, errors="coerce", format=FMT, utc=True)
    df["_seq"] = _num(df.EventSequenceNumber)
    df = df[df._ts.notna() & (df.SensorReadingID != "")]          # ignore broken rows in the history
    hours = max(1, int(round(STREAM_SIM["hours_per_tick"] * scale)))
    clock = df._ts.max()
    now = pd.Timestamp(datetime.now(timezone.utc)).floor("h")
    cap = batch_end()                                             # sensors may not run ahead of the batch data
    end = min(clock + pd.Timedelta(hours=hours), now, cap if cap is not None else now)
    if end <= clock:
        return df.iloc[0:0].drop(columns=["_ts", "_seq"]), {
            "method": f"streaming simulation: sensor clock {clock:%Y-%m-%d %H:%M} already at the end of the batch data "
                      f"({cap:%Y-%m-%d}) - waiting for the next batch month",
            "date_col": "EventTimestampUTC", "target_period": clock.strftime("%Y-%m-%d %H:%M")}
    out = []

    # ---------------------------------------------------------- warehouse loggers (every 3 h)
    wh = df[df.AssetType == "WarehouseZone"]
    for dev, g in wh.groupby("DeviceID"):
        last = g.loc[g._ts.idxmax()]
        times = pd.date_range(last._ts + pd.Timedelta(hours=3), end, freq="3h")
        if not len(times):
            continue
        rec = pd.DataFrame([last.drop(["_ts", "_seq"])] * len(times)).reset_index(drop=True)
        vals = _values(g, len(times), rng)
        rec[vals.columns] = vals
        rec["EventTimestampUTC"] = times.strftime(FMT)
        rec["EventSequenceNumber"] = (last._seq + np.arange(1, len(times) + 1)).astype(int).astype(str)
        drain = np.cumsum(rng.uniform(0, 0.02, len(times)))
        batt = _num(pd.Series([last.BatteryLevelPct])).iloc[0] - drain
        rec["BatteryLevelPct"] = np.where(batt < 84, 100 - (84 - batt), batt).round(1).astype(str)
        out.append(rec)

    # ---------------------------------------------------------- shipment loggers (every hour)
    tr = df[df.AssetType == "Shipment"]
    dl = pd.read_csv(SOURCE_DIR / f"{DLV}.csv", dtype=str, keep_default_na=False)
    dl.columns = [c.lstrip("﻿") for c in dl.columns]
    ships = dl[dl.ShipmentID != ""].drop_duplicates("ShipmentID").copy()
    ships["start"] = pd.to_datetime(ships.DispatchDate, errors="coerce", utc=True)
    ships["hrs"] = _num(ships.TransitHours)
    ships = ships[ships.start.notna() & ships.hrs.notna() & (ships.start < end)]
    have = tr.groupby("ShipmentID")._ts.max()                     # last reading already sent per shipment
    template = tr.iloc[0] if len(tr) else None
    # coordinates: warehouse = its loggers' position, plant = where its shipments start
    wpos = wh.groupby("WarehouseID")[["Latitude", "Longitude"]].first().apply(_num)
    first = tr.loc[tr.groupby("ShipmentID")._ts.idxmin()].merge(
        dl[["ShipmentID", "OriginPlantID"]].drop_duplicates("ShipmentID"), on="ShipmentID")
    ppos = first.groupby("OriginPlantID")[["Latitude", "Longitude"]].agg(lambda s: _num(s).median())
    pools = {cold: tr[(tr.StorageMinTempC == ("2" if cold else "15"))] for cold in (True, False)}
    devices = tr.groupby("ShipmentID").DeviceID.first()              # a shipment keeps its logger
    # reading interval of every historical truck logger = most common gap between its readings (30 or 60 min)
    gaps = (tr.sort_values("_ts").groupby("DeviceID")._ts.diff().dt.total_seconds() / 60).round()
    dev_iv = gaps[gaps > 0].groupby(tr.sort_values("_ts").DeviceID).agg(lambda g: int(g.mode().iloc[0]))
    ship_iv = devices.map(dev_iv).dropna().astype(int)
    kind = ships.set_index("ShipmentID")[["TransportMode", "ColdChainRequiredFlag"]]
    hist = kind.join(ship_iv.rename("iv"), how="inner")
    iv_pool = {k: g.iv.to_numpy() for k, g in hist.groupby(["TransportMode", "ColdChainRequiredFlag"])}
    iv_all = hist.iv.to_numpy() if len(hist) else np.array([60])
    next_dev = int(tr.DeviceID.str.extract(r"(\d+)$")[0].astype(float).max() or 0) + 1 if len(tr) else 1
    for _, s in ships.iterrows():
        if template is None or s.DestinationWarehouseID not in wpos.index or s.OriginPlantID not in ppos.index:
            continue
        if s.ShipmentID in ship_iv.index:                            # trip already streaming: same interval
            iv = int(ship_iv[s.ShipmentID])
        else:                                                       # new trip: like a similar past trip
            iv = int(rng.choice(iv_pool.get((s.TransportMode, s.ColdChainRequiredFlag), iv_all)))
        times = pd.date_range(s.start, s.start + pd.Timedelta(hours=s.hrs), freq=f"{iv}min")
        done = have.get(s.ShipmentID)
        times = times[(times <= end) & ((times > done) if done is not None else True)]
        if not len(times):
            continue
        late = np.asarray(times <= clock)                           # trip part already behind the clock
        cold = s.ColdChainRequiredFlag == "Y"
        rec = pd.DataFrame([template.drop(["_ts", "_seq"])] * len(times)).reset_index(drop=True)
        vals = _values(pools[cold] if len(pools[cold]) else tr, len(times), rng)
        rec[vals.columns] = vals
        k = (times - s.start) / pd.Timedelta(hours=max(s.hrs, 1))
        a, b = ppos.loc[s.OriginPlantID], wpos.loc[s.DestinationWarehouseID]
        rec["Latitude"] = (a.Latitude + (b.Latitude - a.Latitude) * k + rng.normal(0, 0.002, len(times))).round(6).astype(str)
        rec["Longitude"] = (a.Longitude + (b.Longitude - a.Longitude) * k + rng.normal(0, 0.002, len(times))).round(6).astype(str)
        if s.ShipmentID in devices.index:
            device = devices[s.ShipmentID]
        else:                                                       # new shipment: next free logger number
            device, next_dev = f"IOT-TRN-{next_dev:07d}", next_dev + 1
        prev = tr[tr.ShipmentID == s.ShipmentID]._seq.max() if done is not None else 0
        rec["DeviceID"] = device
        rec["ShipmentID"], rec["SSCC18"] = s.ShipmentID, s.SSCC18
        rec["WarehouseID"] = rec["StorageZoneID"] = ""
        rec["StorageMinTempC"], rec["StorageMaxTempC"], rec["MaxHumidityPct"] = ("2", "8", "75") if cold else ("15", "25", "65")
        rec["EventTimestampUTC"] = times.strftime(FMT)
        rec["EventSequenceNumber"] = (prev + np.arange(1, len(times) + 1)).astype(int).astype(str)
        rec["BatteryLevelPct"] = (100 - np.arange(len(times)) * 0.03 * iv / 60).round(1).astype(str)
        if late.any():                                              # read out at the warehouse afterwards
            lat = np.asarray((end - times).total_seconds()).astype(int) + rng.integers(600, 3600, len(times))
            rec.loc[late, "DataLatencySeconds"] = lat[late].astype(str)
            rec.loc[late, "LateArrivalFlag"] = "Y"
        out.append(rec)

    if not out:
        return df.iloc[0:0].drop(columns=["_ts", "_seq"]), {
            "method": (f"streaming simulation: no new readings - sensor clock {clock:%Y-%m-%d %H:%M} is at the end of "
                       f"the batch data ({end:%Y-%m-%d}); waiting for the next batch month"),
            "date_col": "EventTimestampUTC", "target_period": clock.strftime("%Y-%m-%d %H:%M")}
    new = pd.concat(out, ignore_index=True)
    new = _flags(new)
    ev = pd.to_datetime(new.EventTimestampUTC, format=FMT, utc=True)
    new["IngestionTimestampUTC"] = (ev + pd.to_timedelta(_num(new.DataLatencySeconds).fillna(30), unit="s")).dt.strftime(FMT)
    new = new.sort_values(["EventTimestampUTC", "DeviceID"]).reset_index(drop=True)
    start_id = int(df.SensorReadingID.str.extract(r"(\d+)")[0].astype(float).max()) + 1
    new["SensorReadingID"] = [f"IOTR-{i:010d}" for i in range(start_id, start_id + len(new))]
    new = new[[c for c in df.columns if not c.startswith("_")]]
    n_wh = int((new.AssetType == "WarehouseZone").sum())
    n_late = int((new.LateArrivalFlag == "Y").sum())
    return new, {
        "method": (f"streaming simulation: sensor clock {clock:%Y-%m-%d %H:%M} -> {end:%Y-%m-%d %H:%M} UTC; "
                   f"{n_wh} warehouse readings, {len(new) - n_wh} shipment readings "
                   f"({new[new.AssetType == 'Shipment'].ShipmentID.nunique()} shipments, {n_late} late uploads)"),
        "date_col": "EventTimestampUTC",
        "target_period": f"{clock:%Y-%m-%d %H:%M} -> {end:%Y-%m-%d %H:%M}",
    }
