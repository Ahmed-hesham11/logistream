import argparse
import heapq
import json
import os
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from kafka import KafkaProducer

random.seed(42)
np.random.seed(42)

TICK = 72  # simulated seconds per step
STEP_WAIT = 0.5  # real seconds between steps: lower is faster, the data stays the same
# Demo only: shortens all stage delays. Set to 1.0 for realistic timing.
# Values below 1.0 make the data less realistic than the historical Olist durations.
DURATION_SCALE = 0.3
GPS_EVERY = timedelta(minutes=10)
DATA = Path(__file__).resolve().parent.parent / "data" / "raw" / "olist"
# Everything needed to continue the simulation after a restart
STATE_FILE = Path(__file__).resolve().parent / "state.json"

args = argparse.ArgumentParser()
args.add_argument("--start-at", type=datetime.fromisoformat,
                  help="only without state.json: simulated time to start from")
args.add_argument("--first-id", type=int, default=1,
                  help="only without state.json: number of the first new order")
args = args.parse_args()
if (args.start_at or args.first_id != 1) and STATE_FILE.exists():
    raise SystemExit(f"{STATE_FILE} exists, delete nothing: run without --start-at/--first-id")

# Load data
orders = pd.read_csv(DATA / "olist_orders_dataset.csv")
customers = pd.read_csv(DATA / "olist_customers_dataset.csv")
sellers = pd.read_csv(DATA / "olist_sellers_dataset.csv")
items = pd.read_csv(DATA / "olist_order_items_dataset.csv")
geo = pd.read_csv(DATA / "olist_geolocation_dataset.csv")

cols = ["order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date",
        "order_delivered_customer_date", "order_estimated_delivery_date"]
for c in cols:
    orders[c] = pd.to_datetime(orders[c])

# START = latest timestamp in the orders file
START = max(orders[c].max() for c in cols).to_pydatetime().replace(tzinfo=timezone.utc)

# Mean orders per day
mean_daily = orders["order_purchase_timestamp"].dt.date.value_counts().mean()
lam = mean_daily * TICK / 86400

# Stage durations (seconds), kept together per historical row for bootstrapping
full = orders.dropna(subset=cols[:4])
d = pd.DataFrame({
    "order_id": full["order_id"],
    "approve": (full[cols[1]] - full[cols[0]]).dt.total_seconds(),
    "pickup": (full[cols[2]] - full[cols[1]]).dt.total_seconds(),
    "delivery": (full[cols[3]] - full[cols[2]]).dt.total_seconds(),
})
d = d[(d["approve"] > 0) & (d["pickup"] > 0) & (d["delivery"] > 0)]
delays = list(d.itertuples(index=False))

# Coordinates: mean lat/lng per zip prefix
g = geo.groupby("geolocation_zip_code_prefix")[["geolocation_lat", "geolocation_lng"]].mean()
coords = {z: (r.geolocation_lat, r.geolocation_lng) for z, r in g.iterrows()}

cust_list = [(r.customer_id, r.customer_zip_code_prefix, r.customer_state)
             for r in customers.itertuples() if r.customer_zip_code_prefix in coords]
seller_zip = {r.seller_id: r.seller_zip_code_prefix
              for r in sellers.itertuples() if r.seller_zip_code_prefix in coords}
seller_ids = list(seller_zip)
order_seller = items.drop_duplicates("order_id").set_index("order_id")["seller_id"].to_dict()

COURIERS = [f"C-{i:03d}" for i in range(1, 51)]

producer = KafkaProducer(
    bootstrap_servers="localhost:9094",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)
first_sent = []  # filled by the first message of this run


def send(topic, value):
    if not first_sent:
        first_sent.append(value["event_ts"])
        print(f"first event_ts sent: {value['event_ts']} ({topic})", flush=True)
    producer.send(topic, value)


print(f"START={START.isoformat()} speed: {TICK} simulated seconds every {STEP_WAIT} s")

sim_now = START
heap = []      # (event_time, seq, status, order_id)
state = {}     # order_id -> order info
busy = set()   # couriers carrying an order
gps = {}       # order_id -> next GPS time
seq = 0
counter = 0


def save_state():
    py = random.getstate()
    kind, keys, pos, has_gauss, cached = np.random.get_state()
    data = {
        "sim_now": sim_now.isoformat(), "seq": seq, "counter": counter,
        "heap": [[t.isoformat(), n, status, oid] for t, n, status, oid in heap],
        "orders": {oid: {**o, "t_pick": o["t_pick"].isoformat(), "t_done": o["t_done"].isoformat()}
                   for oid, o in state.items()},
        "busy": sorted(busy),
        "gps": {oid: t.isoformat() for oid, t in gps.items()},
        "random": [py[0], list(py[1]), py[2]],
        "np_random": [kind, keys.tolist(), pos, has_gauss, cached],
    }
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(data), encoding="utf-8")
    # atomic, a kill cannot leave half a file. On Windows the replace fails while
    # another program (antivirus, editor) has the file open, so try again.
    for _ in range(50):
        try:
            os.replace(tmp, STATE_FILE)
            return
        except PermissionError:
            time.sleep(0.1)
    os.replace(tmp, STATE_FILE)


if STATE_FILE.exists():
    data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
    ts = datetime.fromisoformat
    sim_now, seq, counter = ts(data["sim_now"]), data["seq"], data["counter"]
    heap = [(ts(t), n, status, oid) for t, n, status, oid in data["heap"]]
    state = {oid: {**o, "t_pick": ts(o["t_pick"]), "t_done": ts(o["t_done"])}
             for oid, o in data["orders"].items()}
    busy = set(data["busy"])
    gps = {oid: ts(t) for oid, t in data["gps"].items()}
    random.setstate((data["random"][0], tuple(data["random"][1]), data["random"][2]))
    np.random.set_state(tuple(data["np_random"]))
    print(f"Resuming from {sim_now.isoformat()} ({len(state)} open orders, next id {counter + 1})", flush=True)
elif args.start_at:
    sim_now, counter = args.start_at, args.first_id - 1
    print(f"No state.json, starting at {sim_now.isoformat()} with order number {args.first_id}", flush=True)

first_batch = True
while True:
    # Advance simulated clock
    sim_now += timedelta(seconds=TICK)

    # New orders: Poisson arrivals, schedule all lifecycle events
    for _ in range(np.random.poisson(lam)):
        counter += 1
        oid = f"O-{counter:06d}"
        row = random.choice(delays)
        cust_id, cust_zip, zone = random.choice(cust_list)
        seller = order_seller.get(row.order_id)
        if seller not in seller_zip:
            seller = random.choice(seller_ids)
        t_assign = sim_now + timedelta(seconds=row.approve * DURATION_SCALE)
        t_pick = t_assign + timedelta(seconds=row.pickup * DURATION_SCALE)
        t_done = t_pick + timedelta(seconds=row.delivery * DURATION_SCALE)
        state[oid] = {
            "customer": cust_id, "zone": zone, "courier": random.choice(COURIERS),
            "src": coords[seller_zip[seller]], "dst": coords[cust_zip],
            "t_pick": t_pick, "t_done": t_done, "gps": False,
        }
        for t, status in [(sim_now, "CREATED"), (t_assign, "ASSIGNED"),
                          (t_pick, "PICKED_UP"), (t_done, "DELIVERED")]:
            seq += 1
            heapq.heappush(heap, (t, seq, status, oid))

    # Courier GPS pings (before events, so pings never follow DELIVERED)
    for oid, nxt in list(gps.items()):
        o = state[oid]
        while nxt <= sim_now and nxt < o["t_done"]:
            f = (nxt - o["t_pick"]) / (o["t_done"] - o["t_pick"])
            send("courier.locations", {
                "courier_id": o["courier"],
                "lat": round(o["src"][0] + f * (o["dst"][0] - o["src"][0]) + random.uniform(-0.01, 0.01), 6),
                "lon": round(o["src"][1] + f * (o["dst"][1] - o["src"][1]) + random.uniform(-0.01, 0.01), 6),
                "event_ts": nxt.isoformat(),
                "order_id": oid, "zone_id": o["zone"], "status": "IN_TRANSIT",
                "dst_lat": round(o["dst"][0], 6), "dst_lon": round(o["dst"][1], 6),
            })
            nxt += GPS_EVERY
        gps[oid] = nxt

    # Send every scheduled event that is due
    while heap and heap[0][0] <= sim_now:
        t, _, status, oid = heapq.heappop(heap)
        o = state[oid]
        if status == "PICKED_UP":
            # One order per courier: switch to a free courier, or skip GPS
            if o["courier"] in busy:
                free = [c for c in COURIERS if c not in busy]
                if free:
                    o["courier"] = random.choice(free)
            if o["courier"] not in busy:
                busy.add(o["courier"])
                o["gps"] = True
                gps[oid] = t + GPS_EVERY
        send("orders.events", {
            "order_id": oid, "customer_id": o["customer"], "status": status,
            "zone_id": o["zone"], "event_ts": t.isoformat(),
        })
        if status != "CREATED":
            send("delivery.events", {
                "order_id": oid, "courier_id": o["courier"],
                "event_type": status, "event_ts": t.isoformat(),
            })
        if status == "DELIVERED":
            if o["gps"]:
                # Final ping at the destination, so the live map drops this order
                send("courier.locations", {
                    "courier_id": o["courier"],
                    "lat": round(o["dst"][0], 6), "lon": round(o["dst"][1], 6),
                    "event_ts": t.isoformat(),
                    "order_id": oid, "zone_id": o["zone"], "status": "DELIVERED",
                    "dst_lat": round(o["dst"][0], 6), "dst_lon": round(o["dst"][1], 6),
                })
                busy.discard(o["courier"])
                gps.pop(oid, None)
            del state[oid]

    # Flush, remember where we are, and wait one real second
    producer.flush()
    save_state()
    if first_batch:
        print(f"first batch sent, sim time {sim_now.isoformat()}", flush=True)
        first_batch = False
    time.sleep(STEP_WAIT)
