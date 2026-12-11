"""Synthetic Enterprise Data Factory — deterministic, scenario-driven generation.

Generates a realistic, interconnected synthetic enterprise:

    suppliers → products → customers → orders (+ line items) → shipments → payments → incidents

Every record carries:
- a reproducible id (uuid5 of the run seed + entity kind + position — same seed ⇒ same ids),
- valid foreign keys and business constraints (qty > 0, totals reconcile, status lifecycles),
- realistic timestamps (growth trend, weekly + yearly seasonality, business-hours weighting).

Scenarios re-tune the distributions (demand, cancellations, delays, defect injection…)
so a "supply_disruption" run genuinely behaves differently from "baseline". The same
seed + config reproduces the dataset byte-for-byte at the structural level.
"""

from __future__ import annotations

import hashlib
import math
import random
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

import numpy as np

_ID_NS = uuid.uuid5(uuid.NAMESPACE_URL, "dataforge/entity-ids")

FIRST = ["Ava", "Liam", "Noah", "Mia", "Ethan", "Zoe", "Lucas", "Emma", "Omar", "Sofia",
         "Kenji", "Priya", "Hugo", "Elena", "Marcus", "Ines", "Tariq", "Freya", "Diego", "Anya"]
LAST = ["Hart", "Okafor", "Silva", "Nguyen", "Kowalski", "Fischer", "Moreau", "Tanaka", "Rossi",
        "Novak", "Andersen", "Duarte", "Haddad", "Lindqvist", "Mensah", "Petrov", "Romero", "Sato"]
COMPANY = ["Northwind", "Apex", "Helios", "Vertex", "Quantum", "Meridian", "Polar", "Cobalt",
           "Atlas", "Zenith", "Orbital", "Granite", "Solstice", "Ironwood", "Bluepeak", "Vantage"]
SUFFIX = ["Group", "Industries", "Labs", "Holdings", "Systems", "Partners", "Works", "Trade"]
STREETS = ["Market St", "Harbor Rd", "Elm Ave", "Industrial Way", "Park Lane", "Union Blvd", "Mill Dr"]

SEGMENTS = ["Consumer", "SMB", "MidMarket", "Enterprise"]
SEGMENT_P = [0.45, 0.28, 0.18, 0.09]
REGIONS = ["North America", "EMEA", "APAC", "LATAM"]
REGION_P = [0.38, 0.27, 0.21, 0.14]
CARRIERS = ["FedEx", "DHL", "Maersk", "UPS", " regional Freight"]
CHANNELS = ["web", "store", "partner", "mobile"]
CHANNEL_P = [0.55, 0.18, 0.12, 0.15]
PAY_METHODS = ["card", "wallet", "transfer", "invoice"]
CATEGORIES = ["Electronics", "Home & Garden", "Sports", "Apparel", "Industrial", "Automotive", "Office", "Health"]
PRODUCT_ADJ = ["Precision", "Modular", "Compact", "Heavy-Duty", "Smart", "Ergonomic", "Ultra", "Core", "Flex", "Pro"]
PRODUCT_NOUN = ["Sensor Kit", "Drill Set", "Router", "Headlamp", "Valve", "Controller", "Camera", "Battery Pack",
                "Workbench", "Thermostat", "Pump", "Switch", "Tracker", "Charger", "Scanner", "Motor"]
ORDER_STATUS = ["delivered", "shipped", "paid", "placed", "cancelled", "returned"]
INCIDENT_KINDS = ["shipment_delay", "stockout", "data_quality", "pipeline", "payment_failure"]
INCIDENT_SEV = ["low", "medium", "high", "critical"]


@dataclass(frozen=True)
class Scenario:
    key: str
    label: str
    description: str
    demand_multiplier: float = 1.0
    trend_daily: float = 0.0009
    cancel_rate: float = 0.05
    return_rate: float = 0.04
    delay_probability: float = 0.12
    defect_rate: float = 0.0
    price_factor: float = 1.0
    discount_rate: float = 0.12
    basket_shift: float = 1.0
    seasonality_amplitude: float = 0.32


SCENARIOS: dict[str, Scenario] = {
    "baseline": Scenario(
        "baseline", "Baseline Operations",
        "Steady-state enterprise operations: normal demand, fulfilment and quality.",
    ),
    "demand_surge": Scenario(
        "demand_surge", "Peak Demand Surge",
        "Black-Friday style surge: ~2x demand, larger baskets, mild fulfilment strain.",
        demand_multiplier=2.1, trend_daily=0.0016, cancel_rate=0.065, delay_probability=0.18,
        basket_shift=1.35,
    ),
    "supply_disruption": Scenario(
        "supply_disruption", "Supply Chain Disruption",
        "Supplier breakdown: late shipments, stockouts, elevated cancellations and delay incidents.",
        demand_multiplier=0.95, cancel_rate=0.09, delay_probability=0.45,
    ),
    "economic_downturn": Scenario(
        "economic_downturn", "Economic Downturn",
        "Recession pressure: ~40% lower demand, smaller baskets, higher returns and discounting.",
        demand_multiplier=0.62, cancel_rate=0.08, return_rate=0.075, basket_shift=0.78,
        price_factor=0.94, discount_rate=0.2, trend_daily=0.0002,
    ),
    "high_growth": Scenario(
        "high_growth", "High Growth Expansion",
        "Aggressive expansion: steep compounding demand trend and rising order values.",
        demand_multiplier=1.3, trend_daily=0.004, basket_shift=1.15,
    ),
    "quality_degradation": Scenario(
        "quality_degradation", "Data Quality Degradation",
        "Upstream system failure: ~6% of records arrive malformed (nulls, bad refs, duplicates) "
        "to exercise quality gates, quarantine and DataOps recovery.",
        defect_rate=0.06,
    ),
}


@dataclass
class GenConfig:
    scenario: str = "baseline"
    seed: str = "42"
    num_customers: int = 2500
    num_products: int = 320
    num_suppliers: int = 45
    num_orders: int = 50000
    window_days: int = 545

    def sanitized(self) -> "GenConfig":
        def clamp(v: int, lo: int, hi: int) -> int:
            return max(lo, min(hi, int(v)))
        return GenConfig(
            scenario=self.scenario if self.scenario in SCENARIOS else "baseline",
            seed=str(self.seed or "42")[:64],
            num_customers=clamp(self.num_customers, 50, 200_000),
            num_products=clamp(self.num_products, 10, 20_000),
            num_suppliers=clamp(self.num_suppliers, 3, 2_000),
            num_orders=clamp(self.num_orders, 10, 3_000_000),
            window_days=clamp(self.window_days, 30, 1_460),
        )

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict | None) -> "GenConfig":
        d = d or {}
        return cls(**{k: d.get(k, getattr(cls(), k)) for k in cls.__dataclass_fields__})


def _dt(day0: datetime, day_idx: int, hour: int, minute: int, second: int) -> datetime:
    return day0 + timedelta(days=int(day_idx), hours=int(hour), minutes=int(minute), seconds=int(second))


class EnterpriseGenerator:
    """One generator instance = one reproducible slice of enterprise history."""

    def __init__(self, cfg: GenConfig, now: datetime | None = None):
        self.cfg = cfg.sanitized()
        self.sc = SCENARIOS[self.cfg.scenario]
        self.seed = self.cfg.seed
        seed_int = int.from_bytes(hashlib.sha256(self.seed.encode()).digest()[:8], "big")
        self.rng = np.random.default_rng(seed_int)            # statistical streams (stable per seed)
        self.pick = random.Random(f"string-pool::{self.seed}")  # label pools
        self.now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        self.start = self.now - timedelta(days=self.cfg.window_days)
        self._event_seq = 0

    # ---------- id + event helpers ----------
    def _id(self, kind: str, i: int) -> str:
        return str(uuid.uuid5(_ID_NS, f"{self.seed}|{kind}|{i}"))

    def _event(self, topic: str, etype: str, entity_id: str, payload: dict, occurred_at: datetime) -> dict:
        self._event_seq += 1
        return {
            "id": self._id(f"event-{topic}", self._event_seq),
            "topic": topic,
            "type": etype,
            "entity_id": entity_id,
            "payload": payload,
            "occurred_at": occurred_at,
            "seed": self.seed,
        }

    # ---------- timestamp machinery ----------
    def _day_weights(self) -> np.ndarray:
        days = np.arange(self.cfg.window_days, dtype=np.float64)
        t = days / max(1, self.cfg.window_days - 1)
        weekly = 1 + 0.22 * np.sin(2 * np.pi * (days % 7) / 7)      # weekday cycle
        yearly = 1 + self.sc.seasonality_amplitude * np.sin(2 * np.pi * days / 365 - 1.1)
        growth = 0.35 + 1.65 * t                                     # business grows over time
        return np.maximum(0.05, weekly * yearly * growth * self.sc.demand_multiplier)

    def _order_datetimes(self, n: int) -> tuple[np.ndarray, list[datetime]]:
        w = self._day_weights()
        probs = w / w.sum()
        day_idx = self.rng.choice(self.cfg.window_days, size=n, p=probs)
        hour_w = np.array([2, 1, 1, 1, 1, 2, 4, 6, 8, 10, 11, 12, 12, 11, 11, 11, 10, 9, 8, 7, 5, 3, 2, 2], dtype=np.float64)
        hours = self.rng.choice(24, size=n, p=hour_w / hour_w.sum())
        minutes = self.rng.integers(0, 60, size=n)
        seconds = self.rng.integers(0, 60, size=n)
        stamps = [
            _dt(self.start, int(d), int(h), int(m), int(s))
            for d, h, m, s in zip(day_idx, hours, minutes, seconds)
        ]
        return day_idx, stamps

    # ---------- master data ----------
    def generate_suppliers(self) -> list[dict]:
        n = self.cfg.num_suppliers
        out = []
        for i in range(n):
            region = self.pick.choices(REGIONS, weights=REGION_P)[0]
            out.append({
                "id": self._id("supplier", i),
                "name": f"{self.pick.choice(COMPANY)} {self.pick.choice(SUFFIX)} Supply Co.",
                "region": region,
                "category": self.pick.choice(CATEGORIES),
                "reliability_score": round(float(self.rng.uniform(0.7, 0.995)), 3),
                "lead_time_days": int(self.rng.integers(3, 22)),
                "contact_email": f"sourcing{i}@{self.pick.choice(COMPANY).lower()}-supply.com",
                "signup_date": self.start - timedelta(days=int(self.rng.integers(200, 900))),
            })
        return out

    def generate_products(self, suppliers: list[dict]) -> list[dict]:
        n = self.cfg.num_products
        out = []
        # disruption ⇒ tighter stock, more SKUs below reorder point
        stock_lo, stock_hi = (0, 400) if self.sc.delay_probability > 0.3 else (40, 1200)
        for i in range(n):
            supplier = suppliers[int(self.rng.integers(0, len(suppliers)))]
            price = round(float(np.exp(self.rng.normal(4.2, 1.0))), 2)  # lognormal price
            price = max(3.5, min(4500.0, price))
            cost = round(price * float(self.rng.uniform(0.45, 0.72)), 2)
            stock = int(self.rng.integers(stock_lo, stock_hi))
            reorder = int(self.rng.integers(80, 220))
            out.append({
                "id": self._id("product", i),
                "name": f"{self.pick.choice(PRODUCT_ADJ)} {self.pick.choice(PRODUCT_NOUN)} {self.pick.choice('ABCKM')}{'%03d' % i}",
                "sku": f"SKU-{self.seed}-{i:06d}",
                "category": supplier["category"],
                "unit_price": price,
                "unit_cost": cost,
                "supplier_id": supplier["id"],
                "stock_level": stock,
                "reorder_point": reorder,
                "low_stock": stock < reorder,
            })
        return out

    def generate_customers(self) -> list[dict]:
        n = self.cfg.num_customers
        out = []
        for i in range(n):
            segment = self.pick.choices(SEGMENTS, weights=SEGMENT_P)[0]
            region = self.pick.choices(REGIONS, weights=REGION_P)[0]
            is_company = segment in ("Enterprise", "MidMarket")
            if is_company:
                name = f"{self.pick.choice(COMPANY)} {self.pick.choice(SUFFIX)}"
            else:
                name = f"{self.pick.choice(FIRST)} {self.pick.choice(LAST)}"
            credit = {"Consumer": 1500, "SMB": 9000, "MidMarket": 60000, "Enterprise": 500000}[segment]
            out.append({
                "id": self._id("customer", i),
                "name": name,
                "email": f"{self.pick.choice(FIRST).lower()}.{i}@{self.pick.choice(COMPANY).lower()}mail.com",
                "segment": segment,
                "region": region,
                "country": {"North America": "USA", "EMEA": "Germany", "APAC": "Japan", "LATAM": "Brazil"}[region],
                "address": f"{int(self.rng.integers(1, 980))} {self.pick.choice(STREETS)}",
                "credit_limit": credit,
                "status": self.pick.choices(["active", "churned", "prospect"], weights=[0.9, 0.06, 0.04])[0],
                "signup_date": self.start - timedelta(days=int(self.rng.integers(0, self.cfg.window_days + 120))),
            })
        return out

    # ---------- transactions ----------
    def generate_orders(self, customers: list[dict], products: list[dict]) -> tuple[list[dict], list[dict], list[dict], list[dict]]:
        """Returns (orders, all_items, shipments, payments)."""
        n = self.cfg.num_orders
        day_idx, stamps = self._order_datetimes(n)
        seg_w = np.array([0.5, 0.75, 1.1, 1.6])  # enterprise orders are worth more
        base_probs = np.array([0.30, 0.34, 0.20, 0.10, 0.04, 0.02])  # basket sizes 1..6
        basket_probs = base_probs ** (1.0 / max(0.2, self.sc.basket_shift))
        basket_probs = basket_probs / basket_probs.sum()
        prod_prices = np.array([p["unit_price"] for p in products])
        prod_cost = np.array([p["unit_cost"] for p in products])

        status_w = np.array([0.78, 0.06, 0.04, 0.03, self.sc.cancel_rate, self.sc.return_rate])
        status_w[:4] += max(0.0, 1.0 - status_w.sum())  # remainder → delivered
        status_w = status_w / status_w.sum()

        orders: list[dict] = []
        items: list[dict] = []
        shipments: list[dict] = []
        payments: list[dict] = []
        for i in range(n):
            cust = customers[int(self.rng.integers(0, len(customers)))]
            seg_boost = seg_w[SEGMENTS.index(cust["segment"])]
            k = int(self.rng.choice([1, 2, 3, 4, 5, 6], p=basket_probs)) if self.rng.random() < seg_boost * 0.75 else 1
            k = max(1, min(6, k + (1 if self.rng.random() < 0.12 * seg_boost else 0)))
            chosen = self.rng.choice(len(products), size=k, replace=False)
            discount = round(float(self.rng.beta(1.2, 6) * self.sc.discount_rate * 3), 4)
            discount = min(0.45, discount)
            order_total = 0.0
            order_units = 0
            order_items: list[dict] = []
            for j, pi in enumerate(chosen):
                qty = int(self.rng.choice([1, 2, 3, 4], p=[0.55, 0.25, 0.12, 0.08]))
                unit_price = round(float(prod_prices[pi]) * self.sc.price_factor * (1 - discount), 2)
                line_total = round(unit_price * qty, 2)
                order_total += line_total
                order_units += qty
                order_items.append({
                    "id": self._id("item", i * 10 + j),
                    "product_id": products[int(pi)]["id"],
                    "quantity": qty,
                    "unit_price": unit_price,
                    "line_total": line_total,
                    "unit_cost": float(prod_cost[pi]),
                })
            channel = self.pick.choices(CHANNELS, weights=CHANNEL_P)[0]
            # business behaviour: cancellation/return risk depends on the order's context
            risk = 1.0
            risk *= {"web": 1.0, "store": 0.45, "partner": 1.9, "mobile": 1.25}[channel]
            risk *= {"Consumer": 1.35, "SMB": 1.0, "MidMarket": 0.7, "Enterprise": 0.45}[cust["segment"]]
            risk *= 1.6 if len(order_items) >= 4 else 1.0
            risk *= 1.45 if cust["region"] in ("APAC", "LATAM") else 1.0
            risk *= 0.6 if discount > 0.15 else 1.0
            p_cancel = min(0.6, self.sc.cancel_rate * risk)
            p_return = min(0.3, self.sc.return_rate * (1.3 if channel == "web" else 0.8))
            u = self.rng.random()
            if u < p_cancel:
                status = "cancelled"
            elif u < p_cancel + p_return:
                status = "returned"
            else:
                status = self.pick.choices(ORDER_STATUS[:4], weights=[0.86, 0.07, 0.04, 0.03])[0]
            order = {
                "id": self._id("order", i),
                "customer_id": cust["id"],
                "order_date": stamps[i],
                "status": status,
                "channel": channel,
                "region": cust["region"],
                "currency": "USD",
                "item_count": len(order_items),
                "units": order_units,
                "total_amount": round(order_total, 2),
                "discount_rate": discount,
            }
            orders.append(order)

            # shipments for anything that moves
            if status in ("shipped", "delivered", "returned"):
                promised = 3 + {"North America": 1, "EMEA": 2, "APAC": 4, "LATAM": 3}[cust["region"]] + int(self.rng.integers(0, 3))
                late = self.rng.random() < self.sc.delay_probability
                transit = promised + (float(self.rng.gamma(2.0, 1.6)) if late else float(self.rng.normal(-0.2, 0.7)))
                transit = max(1, round(transit))
                ship_at = stamps[i] + timedelta(hours=float(self.rng.uniform(4, 46)))
                delivered = status in ("delivered", "returned")
                shipments.append({
                    "id": self._id("shipment", i),
                    "order_id": order["id"],
                    "ship_date": ship_at,
                    "carrier": self.pick.choice([c.strip() for c in CARRIERS]),
                    "promised_days": promised,
                    "transit_days": transit,
                    "delivered_at": ship_at + timedelta(days=transit) if delivered else None,
                    "on_time": transit <= promised,
                    "status": "delivered" if delivered else "in_transit",
                })

            # payments for anything that bills
            if status not in ("cancelled", "placed"):
                method = "invoice" if (cust["segment"] == "Enterprise" and self.rng.random() < 0.55) \
                    else self.pick.choices(PAY_METHODS[:3], weights=[0.55, 0.25, 0.20])[0]
                failed = self.rng.random() < 0.025
                payments.append({
                    "id": self._id("payment", i),
                    "order_id": order["id"],
                    "customer_id": cust["id"],
                    "amount": order["total_amount"],
                    "method": method,
                    "status": "failed" if failed else "succeeded",
                    "paid_at": stamps[i] + timedelta(minutes=float(self.rng.uniform(1, 90))),
                    "attempt": 1,
                })
            items.extend([{**it, "order_id": order["id"]} for it in order_items])
        self._inject_defects(orders, items)
        return orders, items, shipments, payments

    def _inject_defects(self, orders: list[dict], items: list[dict]) -> None:
        """quality_degradation scenario: corrupt a slice of raw records so quality
        gates, quarantine and DataOps recovery have something real to catch."""
        if self.sc.defect_rate <= 0 or not orders:
            return
        n_defect = max(1, int(len(orders) * self.sc.defect_rate))
        picks = self.rng.choice(len(orders), size=n_defect, replace=False)
        for p in picks:
            kind = self.pick.choice(["null_ref", "negative_qty", "bad_total", "unknown_product"])
            order = orders[int(p)]
            if kind == "null_ref":
                order["customer_id"] = None
            elif kind == "negative_qty":
                for it in items:
                    if it["order_id"] == order["id"]:
                        it["quantity"] = -abs(int(it["quantity"]))
                        it["line_total"] = round(it["unit_price"] * it["quantity"], 2)
                        break
            elif kind == "bad_total":
                order["total_amount"] = "N/A"  # type: ignore[assignment]
            elif kind == "unknown_product":
                order_items = [it for it in items if it["order_id"] == order["id"]]
                if order_items:
                    order_items[0]["product_id"] = "PRD-UNKNOWN-9999"

    # ---------- incidents ----------
    def generate_incidents(self, orders: list[dict], products: list[dict], suppliers: list[dict]) -> list[dict]:
        n = int(self.rng.integers(10, 19))
        kind_w = [0.3, 0.2, 0.15, 0.15, 0.2]
        if self.sc.delay_probability > 0.3:
            kind_w = [0.45, 0.3, 0.1, 0.05, 0.1]
        out = []
        for i in range(n):
            kind = self.pick.choices(INCIDENT_KINDS, weights=kind_w)[0]
            detected = self.now - timedelta(hours=float(self.rng.uniform(1, self.cfg.window_days * 24)))
            sev = self.pick.choices(INCIDENT_SEV, weights=[0.4, 0.35, 0.18, 0.07])[0]
            open_it = self.rng.random() < 0.35
            entity_type = {"shipment_delay": "order", "stockout": "product", "data_quality": "dataset",
                           "pipeline": "pipeline", "payment_failure": "order"}[kind]
            entity_id = ""
            if entity_type == "order" and orders:
                entity_id = orders[int(self.rng.integers(0, len(orders)))]["id"]
            elif entity_type == "product" and products:
                entity_id = products[int(self.rng.integers(0, len(products)))]["id"]
            elif suppliers:
                entity_id = suppliers[int(self.rng.integers(0, len(suppliers)))]["id"]
            out.append({
                "id": self._id("incident", i),
                "kind": kind,
                "severity": sev,
                "title": {
                    "shipment_delay": "Carrier delay exceeding SLA",
                    "stockout": "Stock level below reorder point",
                    "data_quality": "Validation failures in incoming batch",
                    "pipeline": "Pipeline stage latency breach",
                    "payment_failure": "Payment authorization failure spike",
                }[kind],
                "detail": f"Auto-detected {kind.replace('_', ' ')} under scenario '{self.sc.key}'.",
                "entity_type": entity_type,
                "entity_id": entity_id,
                "status": "open" if open_it else "resolved",
                "detected_at": detected,
                "resolved_at": None if open_it else detected + timedelta(hours=float(self.rng.uniform(2, 72))),
            })
        return out

    # ---------- orchestration ----------
    def generate(self) -> dict[str, Any]:
        """Full historical slice. Returns event dicts grouped under 'events' plus stats."""
        suppliers = self.generate_suppliers()
        products = self.generate_products(suppliers)
        customers = self.generate_customers()
        orders, items, shipments, payments = self.generate_orders(customers, products)
        incidents = self.generate_incidents(orders, products, suppliers)

        events: list[dict] = []
        for c in customers:
            events.append(self._event("customers", "master_data", c["id"], c, c["signup_date"]))
        for s in suppliers:
            events.append(self._event("suppliers", "master_data", s["id"], s, s["signup_date"]))
        for p in products:
            events.append(self._event("products", "master_data", p["id"], p, self.start))
        items_by_order: dict[str, list[dict]] = {}
        for it in items:
            items_by_order.setdefault(it["order_id"], []).append(it)
        for o in orders:
            body = dict(o)
            body["items"] = items_by_order.get(o["id"], [])
            events.append(self._event("orders", "order_created", o["id"], body, o["order_date"]))
        for s in shipments:
            events.append(self._event("shipments", "shipment_created", s["id"], s, s["ship_date"]))
        for p in payments:
            events.append(self._event("payments", "payment_recorded", p["id"], p, p["paid_at"]))
        for inc in incidents:
            events.append(self._event("incidents", "incident_detected", inc["id"], inc, inc["detected_at"]))

        stats = {
            "customers": len(customers), "suppliers": len(suppliers), "products": len(products),
            "orders": len(orders), "order_items": len(items), "shipments": len(shipments),
            "payments": len(payments), "incidents": len(incidents), "events": len(events),
        }
        return {"events": events, "stats": stats, "config": self.cfg.to_dict(), "scenario": asdict(self.sc)}

    def generate_live_batch(self, product_refs: list[dict], n_orders: int = 24) -> dict[str, Any]:
        """Continuous real-time mode: a small batch of events stamped 'now'.

        New customers sign up in the batch; orders reference the new customers and
        live products (fetched from the silver layer by the caller), keeping every
        foreign key valid while the enterprise keeps trading in real time.
        """
        if not product_refs:
            suppliers = self.generate_suppliers()
            product_refs = self.generate_products(suppliers)[:40]
        now = self.now
        n_new_customers = max(2, n_orders // 6)
        customers = []
        base_idx = int(now.timestamp() // 60)  # minute-unique positions ⇒ no id collisions across batches
        for i in range(n_new_customers):
            segment = self.pick.choices(SEGMENTS, weights=SEGMENT_P)[0]
            name = f"{self.pick.choice(COMPANY)} {self.pick.choice(SUFFIX)}" if segment in ("Enterprise", "MidMarket") \
                else f"{self.pick.choice(FIRST)} {self.pick.choice(LAST)}"
            customers.append({
                "id": self._id("live-customer", base_idx * 100 + i),
                "name": name,
                "email": f"live.{base_idx}.{i}@stream.dataforge.io",
                "segment": segment,
                "region": self.pick.choices(REGIONS, weights=REGION_P)[0],
                "country": "—",
                "address": "—",
                "credit_limit": {"Consumer": 1500, "SMB": 9000, "MidMarket": 60000, "Enterprise": 500000}[segment],
                "status": "active",
                "signup_date": now,
            })
        events: list[dict] = []
        for c in customers:
            events.append(self._event("customers", "master_data", c["id"], c, now))
        n_orders = max(1, min(400, n_orders))
        for i in range(n_orders):
            cust = customers[int(self.rng.integers(0, len(customers)))]
            k = int(self.rng.choice([1, 2, 3], p=[0.55, 0.32, 0.13]))
            chosen = self.rng.choice(len(product_refs), size=k, replace=False)
            ts = now - timedelta(seconds=float(self.rng.uniform(0, 540)))
            total, units, oitems = 0.0, 0, []
            for j, pi in enumerate(chosen):
                prod = product_refs[int(pi)]
                qty = int(self.rng.choice([1, 2, 3], p=[0.6, 0.28, 0.12]))
                price = round(float(prod["unit_price"]) * self.sc.price_factor, 2)
                total += price * qty
                units += qty
                oitems.append({
                    "id": self._id("live-item", base_idx * 1000 + i * 10 + j),
                    "product_id": prod["id"],
                    "quantity": qty,
                    "unit_price": price,
                    "line_total": round(price * qty, 2),
                    "unit_cost": float(prod["unit_cost"]),
                })
            status = self.pick.choices(ORDER_STATUS, weights=[0.25, 0.3, 0.15, 0.2, self.sc.cancel_rate, 0.02])[0]
            oid = self._id("live-order", base_idx * 1000 + i)
            order = {
                "id": oid, "customer_id": cust["id"], "order_date": ts, "status": status,
                "channel": self.pick.choices(CHANNELS, weights=CHANNEL_P)[0], "region": cust["region"],
                "currency": "USD", "item_count": len(oitems), "units": units,
                "total_amount": round(total, 2), "discount_rate": 0.0, "items": oitems,
            }
            events.append(self._event("orders", "order_created", oid, order, ts))
            if status in ("shipped", "delivered", "returned"):
                transit = max(1, round(float(self.rng.normal(4, 1.4))))
                events.append(self._event("shipments", "shipment_created", self._id("live-shipment", base_idx * 1000 + i), {
                    "id": self._id("live-shipment", base_idx * 1000 + i), "order_id": oid,
                    "ship_date": ts, "carrier": self.pick.choice([c.strip() for c in CARRIERS]),
                    "promised_days": 5, "transit_days": transit, "delivered_at": None,
                    "on_time": transit <= 5, "status": "in_transit",
                }, ts))
            if status not in ("cancelled", "placed"):
                events.append(self._event("payments", "payment_recorded", self._id("live-payment", base_idx * 1000 + i), {
                    "id": self._id("live-payment", base_idx * 1000 + i), "order_id": oid,
                    "customer_id": cust["id"], "amount": round(total, 2),
                    "method": self.pick.choice(PAY_METHODS[:3]), "status": "succeeded",
                    "paid_at": ts, "attempt": 1,
                }, ts))
        return {"events": events, "stats": {"events": len(events), "orders": n_orders,
                                            "new_customers": n_new_customers}}
