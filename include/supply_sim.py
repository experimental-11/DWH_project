"""Supply-chain simulation for the Phase 2 source files (02 manufacturing, 03 deliveries, 04 warehouse).

Plain bootstrap resampling (used for sales) does not work for these files: they describe one
connected flow, and copying rows breaks it (a batch number produced twice, the same lot twice on
the same day, stock that does not carry over from yesterday). So each new month is SIMULATED:

  02 manufacturing  New production orders, sampled from history (same mix of medicines, plants,
                    quantities, costs, delays, quality results). Each gets a NEW order number and
                    a NEW batch number, and is released during the new month. All other dates of
                    the order move with the release date, so lead times and shelf life stay real.
  03 deliveries     Every released batch of the new month is shipped to warehouses, copying the
                    delivery pattern of an earlier batch of the SAME medicine (destinations, number
                    of shipment lines, carrier, transit times, damage/short rates). The whole
                    released quantity is shipped. New shipment IDs, SSCC codes and seal numbers.
                    received = shipped - damaged - short; OTIF = on time AND in full.
  04 warehouse      One row per lot per day (the real grain). Lots still in stock at the end of
                    the previous month ROLL FORWARD day by day (yesterday's closing = today's
                    opening). Deliveries that arrive this month become NEW lots (quarantine for
                    1-3 days, then available). Every day a lot ships about its own historical daily
                    rate; it ends when it is empty (Depleted) or reaches its expiry date (Expired).
                    Rates follow the history: ~10% of stock reserved, damage on ~1% of days,
                    cycle counts on ~3.5% of days, FEFO missed on ~3.6% of picking days.

All three files move to the SAME new month: the month after the latest warehouse snapshot.
"""
from __future__ import annotations

import re

import numpy as np
import pandas as pd

from config import SOURCE_DIR

MFG, DLV, WH = "02_manufacturing_data", "03_manufacturer_delivery_data", "04_warehouse_data"


def _read(key: str) -> pd.DataFrame:
    df = pd.read_csv(SOURCE_DIR / f"{key}.csv", dtype=str, keep_default_na=False)
    df.columns = [c.lstrip("﻿") for c in df.columns]
    return df


def target_month() -> pd.Period:
    """The new month = the month after the latest warehouse snapshot (shared by 02, 03 and 04)."""
    snap = pd.to_datetime(_read(WH)["SnapshotDate"], errors="coerce")
    return snap.max().to_period("M") + 1


def _num(s):
    return pd.to_numeric(s, errors="coerce")


def _istr(v):
    return str(int(round(v)))


def _next_seq(values: pd.Series, pattern: str) -> int:
    nums = values.str.extract(pattern)[0].dropna()
    return int(pd.to_numeric(nums).max()) + 1 if len(nums) else 1


# ----------------------------------------------------------------------------- 02 manufacturing
def simulate_manufacturing(df: pd.DataFrame, rng, scale: float, target: pd.Period):
    released = pd.to_datetime(df["BatchReleaseDate"], errors="coerce")
    months = released.dropna().dt.to_period("M")
    counts = months.value_counts()
    same = counts.get(target - 12, counts.mean())
    n = max(1, int(round(same * scale)))                          # seasonal: same month last year

    src = df[(df["BatchStatus"] != "") & released.notna()]
    batch = src.sample(n=n, replace=True, random_state=rng.integers(1e9)).reset_index(drop=True)

    # new release day inside the target month; every other date of the order moves with it
    days = pd.date_range(target.start_time, target.end_time.normalize(), freq="D")
    new_rel = pd.Series(rng.choice(days, size=n))
    delta = new_rel.to_numpy() - pd.to_datetime(batch["BatchReleaseDate"]).to_numpy()
    for c in ["OrderDate", "PlannedStartDate", "PlannedCompletionDate", "ActualStartDate", "ActualCompletionDate",
              "QualitySampleDate", "BatchReleaseDate", "ExpiryDate"]:
        batch[c] = (pd.to_datetime(batch[c]) + pd.to_timedelta(delta)).dt.strftime("%Y-%m-%d")
    ts = pd.to_datetime(batch["RecordCreatedTimestampUTC"], errors="coerce", utc=True)
    batch["RecordCreatedTimestampUTC"] = (ts + pd.to_timedelta(delta)).dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    # new order and batch numbers, continuing the existing sequences
    b_start = _next_seq(df["ProductionBatchID"], r"^B\d{2}-PLT\d+-(\d+)$")
    order_year = pd.to_datetime(batch["OrderDate"]).dt.year
    next_mo = {}                                                  # order numbers run per year: MO-<year>-<n>
    mo_ids = []
    for y in order_year:
        if y not in next_mo:
            next_mo[y] = _next_seq(df["ManufacturingOrderID"], rf"^MO-{y}-(\d+)$")
        mo_ids.append(f"MO-{y}-{next_mo[y]:05d}")
        next_mo[y] += 1
    batch["ManufacturingOrderID"] = mo_ids
    batch["ProductionBatchID"] = [f"B{str(y)[2:]}-{p}-{b_start + i:06d}"
                                  for i, (y, p) in enumerate(zip(order_year, batch["PlantID"]))]
    return batch, {"method": "simulated production orders (new batch numbers, released in the new month)",
                   "target_period": str(target), "date_col": "BatchReleaseDate"}


# ----------------------------------------------------------------------------- 03 deliveries
def simulate_deliveries(df: pd.DataFrame, rng, target: pd.Period):
    mfg = _read(MFG)
    rel = pd.to_datetime(mfg["BatchReleaseDate"], errors="coerce")
    shipped_before = set(df["ProductionBatchID"])
    todo = mfg[(rel.dt.to_period("M") == target) & (mfg["BatchStatus"] == "Released")
               & ~mfg["ProductionBatchID"].isin(shipped_before) & (mfg["ProductionBatchID"] != "")]
    hist = df.merge(mfg[["ProductionBatchID", "BatchReleaseDate", "ReleasedQuantityPacks"]], on="ProductionBatchID")
    by_med = {m: g for m, g in hist.groupby("MedicineID")}

    ship_seq = _next_seq(df["ShipmentID"], r"^MFG-SHP-(\d+)$")
    sscc_seq = int(_num(df["SSCC18"]).max()) + 1
    seal_seq = _next_seq(df["SealNumber"], r"^SEAL-(\d+)$")
    out = []
    for _, b in todo.iterrows():
        pool = by_med.get(b["MedicineID"], hist)
        tmpl_batch = rng.choice(pool["ProductionBatchID"].unique())
        t = pool[pool["ProductionBatchID"] == tmpl_batch].copy()
        rel_old = pd.to_datetime(t["BatchReleaseDate"].iloc[0])
        shift = pd.to_datetime(b["BatchReleaseDate"]) - rel_old
        share = _num(t["ShippedQuantityPacks"]) / _num(t["ShippedQuantityPacks"]).sum()
        qty = (share * float(_num(pd.Series([b["ReleasedQuantityPacks"]])).iloc[0])).round()
        qty.iloc[-1] += float(_num(pd.Series([b["ReleasedQuantityPacks"]])).iloc[0]) - qty.sum()   # totals match
        for col in ["DispatchDate", "PromisedDeliveryDate", "ActualDeliveryDate"]:
            t[col] = (pd.to_datetime(t[col]) + shift).dt.strftime("%Y-%m-%d")
        ship_map = {}
        for sid in t["ShipmentID"]:
            if sid not in ship_map:
                ship_map[sid] = (f"MFG-SHP-{ship_seq:07d}", str(sscc_seq).zfill(18), f"SEAL-{seal_seq:08d}")
                ship_seq += 1; sscc_seq += 1; seal_seq += 1
        t["SSCC18"] = [ship_map[s][1] for s in t["ShipmentID"]]
        t["SealNumber"] = [ship_map[s][2] for s in t["ShipmentID"]]
        t["ShipmentID"] = [ship_map[s][0] for s in t["ShipmentID"]]
        dmg = np.minimum(_num(t["DamagedQuantityPacks"]).to_numpy(), qty.to_numpy())
        short = np.minimum(_num(t["ShortQuantityPacks"]).to_numpy(), qty.to_numpy() - dmg)
        per_pack = _num(t["FreightCostPerPackUSD"]).to_numpy()
        t["ShippedQuantityPacks"] = [_istr(v) for v in qty]
        t["DamagedQuantityPacks"] = [_istr(v) for v in dmg]
        t["ShortQuantityPacks"] = [_istr(v) for v in short]
        t["ReceivedQuantityPacks"] = [_istr(v) for v in qty.to_numpy() - dmg - short]
        t["FreightCostUSD"] = [f"{v:.2f}" for v in per_pack * qty.to_numpy()]
        t["FreightCostPerPackUSD"] = [f"{v:.4f}" for v in per_pack]
        t["ManufacturingOrderID"] = b["ManufacturingOrderID"]
        t["ProductionBatchID"] = b["ProductionBatchID"]
        t["MedicineID"], t["GTIN14"] = b["MedicineID"], b["GTIN14"]
        on_time = pd.to_datetime(t["ActualDeliveryDate"]) <= pd.to_datetime(t["PromisedDeliveryDate"])
        in_full = (dmg == 0) & (short == 0)
        t["OnTimeDeliveryFlag"] = np.where(on_time, "Y", "N")
        t["InFullDeliveryFlag"] = np.where(in_full, "Y", "N")
        t["OTIFFlag"] = np.where(on_time & in_full, "Y", "N")
        out.append(t[df.columns])
    batch = pd.concat(out, ignore_index=True) if out else df.head(0).copy()
    return batch, {"method": "simulated deliveries of the new month's batches (pattern of an earlier batch "
                             "of the same medicine)", "target_period": str(target), "date_col": "DispatchDate"}


# ----------------------------------------------------------------------------- 04 warehouse
def simulate_warehouse(df: pd.DataFrame, rng, target: pd.Period):
    d = df.copy()
    qcols = [c for c in d.columns if c.endswith("Packs")]
    for c in qcols + ["DaysToExpiry"]:
        d[c] = _num(d[c])
    d["_date"] = pd.to_datetime(d["SnapshotDate"], errors="coerce")
    d = d[d["_date"].notna() & (d["InventorySnapshotID"] != "")]
    days = pd.date_range(target.start_time, target.end_time.normalize(), freq="D")
    month_start = days[0]

    # daily outflow rate of every historical lot (active days only) -> rates for new lots by medicine
    active = d[d["InventoryStatus"].isin(["Available", "Near expiry"])]
    lot_rate = active.groupby("WarehouseLotID")["ShippedQuantityPacks"].mean()
    med_rates = active.groupby("MedicineID")["ShippedQuantityPacks"].mean()
    accuracy_pool = _num(d.loc[d["OrderPickingAccuracyPct"] != "", "OrderPickingAccuracyPct"]).dropna().to_numpy()
    dock_pool = _num(d.loc[d["DockToStockHours"] != "", "DockToStockHours"]).dropna().to_numpy()
    # count differences copied from real cycle counts (about 40% of real counts find no difference)
    variance_pool = _num(d.loc[d["CycleCountPerformedFlag"] == "Y", "CycleCountVariancePacks"]).dropna().to_numpy()
    if not len(variance_pool):
        variance_pool = np.array([0, 0, -3, -2, -1, 1, 2])

    # 1) lots still in stock at the end of the previous month
    last = d.sort_values("_date").groupby("WarehouseLotID").tail(1)
    carry = last[(last["_date"] == month_start - pd.Timedelta(days=1)) & (last["ClosingQuantityPacks"] > 0)
                 & ~last["InventoryStatus"].isin(["Expired", "Depleted"])]
    lots = []
    for _, r in carry.iterrows():
        q_days_left = 1 if r["InventoryStatus"] == "Quarantined" else 0
        lots.append(dict(row=r, start=month_start, opening=float(r["ClosingQuantityPacks"]), received=0.0,
                         rate=float(lot_rate.get(r["WarehouseLotID"], med_rates.get(r["MedicineID"], 77.5))),
                         quarantine_left=q_days_left, new=False))

    # 2) new lots: deliveries that arrive this month and have no lot yet
    dlv = _read(DLV)
    arr = pd.to_datetime(dlv["ActualDeliveryDate"], errors="coerce")
    have = set(zip(d["InboundShipmentID"], d["InboundShipmentLineNumber"]))
    new_dlv = dlv[(arr.dt.to_period("M") == target) & (dlv["ShipmentID"] != "")
                  & ~pd.Series(list(zip(dlv["ShipmentID"], dlv["ShipmentLineNumber"]))).isin(have).to_numpy()]
    mfg = _read(MFG)[["ProductionBatchID", "ExpiryDate"]].drop_duplicates("ProductionBatchID")
    new_dlv = new_dlv.merge(mfg, on="ProductionBatchID", how="left")
    zone_hist = d.drop_duplicates("WarehouseLotID")[["WarehouseID", "MedicineID", "StorageZoneID", "StorageCondition",
                                                       "AllocatedBinCapacityPacks"]]
    wh_info = d.drop_duplicates("WarehouseID").set_index("WarehouseID")[["WarehouseGLN", "WarehouseName",
                                                                          "WarehouseTotalCapacityPacks"]]
    lot_seq = _next_seq(df["WarehouseLotID"], r"^WHLOT-(\d+)$")
    for _, s in new_dlv.iterrows():
        z = zone_hist[(zone_hist["WarehouseID"] == s["DestinationWarehouseID"]) & (zone_hist["MedicineID"] == s["MedicineID"])]
        if z.empty:
            cond = "2-8 C" if s["ColdChainRequiredFlag"] == "Y" else "15-25 C"
            z = zone_hist[(zone_hist["WarehouseID"] == s["DestinationWarehouseID"]) & (zone_hist["StorageCondition"] == cond)]
        if z.empty or s["DestinationWarehouseID"] not in wh_info.index or not s.get("ExpiryDate"):
            continue
        zr = z.iloc[rng.integers(len(z))]
        w = wh_info.loc[s["DestinationWarehouseID"]]
        row = pd.Series({"WarehouseLotID": f"WHLOT-{lot_seq:07d}", "InboundShipmentID": s["ShipmentID"],
                         "InboundShipmentLineNumber": s["ShipmentLineNumber"], "ProductionBatchID": s["ProductionBatchID"],
                         "MedicineID": s["MedicineID"], "GTIN14": s["GTIN14"], "WarehouseID": s["DestinationWarehouseID"],
                         "WarehouseGLN": w["WarehouseGLN"], "WarehouseName": w["WarehouseName"],
                         "StorageZoneID": zr["StorageZoneID"], "StorageCondition": zr["StorageCondition"],
                         "BatchExpiryDate": s["ExpiryDate"], "AllocatedBinCapacityPacks": zr["AllocatedBinCapacityPacks"],
                         "WarehouseTotalCapacityPacks": w["WarehouseTotalCapacityPacks"], "SourceSystem": "WMS_DAILY_SNAPSHOT"})
        lot_seq += 1
        lots.append(dict(row=row, start=pd.to_datetime(s["ActualDeliveryDate"]), opening=0.0,
                         received=float(_num(pd.Series([s["ReceivedQuantityPacks"]])).iloc[0]),
                         rate=float(med_rates.get(s["MedicineID"], 77.5)), quarantine_left=int(rng.integers(1, 4)),
                         new=True))

    # 3) roll every lot forward day by day
    snap_seq = _next_seq(df["InventorySnapshotID"], r"^INV-(\d+)$")
    rows = []
    for lot in lots:
        r, stock, q_left = lot["row"], lot["opening"], lot["quarantine_left"]
        expiry = pd.to_datetime(r["BatchExpiryDate"])
        for day in days[days >= lot["start"]]:
            opening = stock
            received = putaway = damaged = shipped = picked = expired = adj = variance = 0.0
            dock, acc, cycle = "", "", "N"
            if lot["new"] and day == lot["start"]:
                received = lot["received"]
                damaged = float(min(received, rng.integers(0, 15))) if rng.random() < 0.3 else 0.0
                putaway = received - damaged
                dock = f"{rng.choice(dock_pool):.1f}" if len(dock_pool) else "8.0"
            days_left = (expiry - day).days
            quarantined = q_left > 0
            if days_left <= 0:                                        # expiry day: write the rest off
                expired = opening + received - damaged
            elif not quarantined and opening > 0:
                shipped = float(min(opening, max(0, rng.poisson(max(lot["rate"], 1.0)))))
                picked = float(round(shipped * rng.uniform(0.93, 1.0)))
                if rng.random() < 0.011:
                    damaged = float(min(opening - shipped, rng.integers(1, 10)))
                if rng.random() < 0.035:
                    cycle, variance = "Y", float(rng.choice(variance_pool))
                    adj = variance if rng.random() < 0.4 else 0.0
                    adj = max(adj, -(opening - shipped - damaged))
                acc = f"{rng.choice(accuracy_pool):.2f}" if picked > 0 and len(accuracy_pool) else ""
            closing = opening + received - shipped - damaged - expired + adj
            closing = max(closing, 0.0)
            quarantine_qty = closing if quarantined else 0.0
            reserved = 0.0 if quarantined or closing == 0 else float(round(closing * rng.uniform(0.05, 0.15)))
            available = closing - quarantine_qty - reserved
            if days_left <= 0:
                status, activity = "Expired", "Expiry disposal pending"
            elif quarantined:
                status = "Quarantined"
                activity = "Receive and putaway" if received > 0 else "Storage monitoring"
            elif closing == 0:
                status, activity = "Depleted", "Pick and dispatch"
            else:
                status = "Near expiry" if days_left <= 180 else "Available"
                activity = "Cycle count" if cycle == "Y" else "Pick and dispatch"
            fefo = "N" if picked > 0 and rng.random() < 0.036 else "Y"
            rec = r.to_dict()
            rec.update({"InventorySnapshotID": f"INV-{snap_seq:09d}", "SnapshotDate": day.strftime("%Y-%m-%d"),
                        "DaysToExpiry": _istr(max(days_left, 0)), "InventoryStatus": status,
                        "OpeningQuantityPacks": _istr(opening), "ReceivedQuantityPacks": _istr(received),
                        "PutawayQuantityPacks": _istr(putaway), "QuarantineQuantityPacks": _istr(quarantine_qty),
                        "AvailableQuantityPacks": _istr(available), "ReservedQuantityPacks": _istr(reserved),
                        "PickedQuantityPacks": _istr(picked), "ShippedQuantityPacks": _istr(shipped),
                        "TransferInQuantityPacks": "0", "TransferOutQuantityPacks": "0",
                        "DamagedQuantityPacks": _istr(damaged), "ExpiredQuantityPacks": _istr(expired),
                        "AdjustmentQuantityPacks": _istr(adj), "ClosingQuantityPacks": _istr(closing),
                        "StockoutFlag": "Y" if available == 0 and not quarantined else "N",
                        "NearExpiryFlag": "Y" if 0 < days_left <= 180 and closing > 0 else "N",
                        "FEFOComplianceFlag": fefo, "CycleCountPerformedFlag": cycle,
                        "CycleCountVariancePacks": _istr(variance), "DockToStockHours": dock,
                        "OrderPickingAccuracyPct": acc, "WarehouseActivityStatus": activity})
            rows.append(rec)
            snap_seq += 1
            stock = closing
            if quarantined:
                q_left -= 1
            if closing == 0:                                       # lot finished (depleted or expired)
                break
    batch = pd.DataFrame(rows, columns=df.columns) if rows else df.head(0).copy()
    batch = batch.fillna("")
    return batch, {"method": f"simulated daily lot snapshots ({len(carry)} lots carried over, "
                             f"{sum(l['new'] for l in lots)} new lots from this month's deliveries)",
                   "target_period": str(target), "date_col": "SnapshotDate"}


def simulate(key: str, df: pd.DataFrame, rng, scale: float):
    target = target_month()
    if key == MFG:
        return simulate_manufacturing(df, rng, scale, target)
    if key == DLV:
        return simulate_deliveries(df, rng, target)
    if key == WH:
        return simulate_warehouse(df, rng, target)
    raise KeyError(key)
