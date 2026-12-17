"""Credit Card Transaction Simulator -> Kafka (everything in ONE file).

This single file contains the exact logic and default values of:
    config.py, models.py, utils.py, customer_generator.py, merchant_generator.py,
    fraud_engine.py, transaction_generator.py, producer_normal.py,
    producer_fraud_transaction.py, producer_fraud_card.py, consumer.py,
    update_csv_email.py

Run:
    python producer.py                 # same as the old normal producer (default)
    python producer.py --mode fraud    # same as producer_fraud_transaction.py
    python producer.py --mode card     # same as producer_fraud_card.py
    python producer.py --mode consume  # same as consumer.py
    python producer.py --update-email  # same as update_csv_email.py (CSV email column)
    add --dry-run to any producer mode to print messages instead of sending to Kafka
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
import math
import os
import random
import signal
import sys
import time
from collections import deque
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Deque

import numpy as np
import pandas as pd
from dotenv import load_dotenv
from faker import Faker

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

## Update card number to a specific value for testing purposes (used by --mode card)
CARD_NUMBER = "5008514036965665"

## Email written by --update-email (same as update_csv_email.py)
CSV_EMAIL = "databeli14@gmail.com"


# =========================================================================== #
# config.py
# =========================================================================== #
@dataclass(frozen=True)
class Settings:
    bootstrap_servers: str
    api_key: str
    api_secret: str
    topic_name: str
    transactions_per_second: int
    fraud_percentage: float
    total_customers: int
    total_merchants: int
    random_seed: int
    base_dir: Path


def load_settings(base_dir: Path | str | None = None, require_kafka: bool = True) -> Settings:
    """Load application settings from the environment and `.env` file."""
    root = Path(base_dir) if base_dir else Path(__file__).resolve().parent
    env_path = root / ".env"
    load_dotenv(env_path, override=False)

    settings = Settings(
        bootstrap_servers=os.getenv("BOOTSTRAP_SERVERS", "").strip(),
        api_key=os.getenv("API_KEY", "").strip(),
        api_secret=os.getenv("API_SECRET", "").strip(),
        topic_name=os.getenv("TOPIC_NAME", "credit_card_transactions").strip(),
        transactions_per_second=int(os.getenv("TRANSACTIONS_PER_SECOND", "5")),
        fraud_percentage=float(os.getenv("FRAUD_PERCENTAGE", "0.08")),
        total_customers=int(os.getenv("TOTAL_CUSTOMERS", "1000")),
        total_merchants=int(os.getenv("TOTAL_MERCHANTS", "200")),
        random_seed=int(os.getenv("RANDOM_SEED", "42")),
        base_dir=root,
    )
    validate_settings(settings, require_kafka)
    return settings


def validate_settings(settings: Settings, require_kafka: bool = True) -> None:
    if require_kafka:
        required = {
            "BOOTSTRAP_SERVERS": settings.bootstrap_servers,
            "API_KEY": settings.api_key,
            "API_SECRET": settings.api_secret,
        }
        missing = [name for name, value in required.items() if not value]
        if missing:
            raise ValueError(
                "Missing required environment variables: " + ", ".join(missing)
            )

    if settings.transactions_per_second <= 0:
        raise ValueError("TRANSACTIONS_PER_SECOND must be positive")
    if not 0 <= settings.fraud_percentage <= 1:
        raise ValueError("FRAUD_PERCENTAGE must be between 0 and 1")
    if settings.total_customers <= 0:
        raise ValueError("TOTAL_CUSTOMERS must be positive")
    if settings.total_merchants <= 0:
        raise ValueError("TOTAL_MERCHANTS must be positive")


# =========================================================================== #
# models.py
# =========================================================================== #
@dataclass(slots=True)
class Customer:
    customer_id: str
    first_name: str
    last_name: str
    gender: str
    age: int
    city: str
    state: str
    country: str
    annual_income: float
    customer_segment: str
    account_open_date: str
    risk_score: float
    preferred_spending_min: float
    preferred_spending_max: float
    preferred_city: str
    preferred_country: str
    trusted_device_id: str
    card_number: str
    card_type: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(slots=True)
class Merchant:
    merchant_id: str
    merchant_name: str
    merchant_category: str
    city: str
    country: str
    merchant_risk: str
    is_blacklisted: bool

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(slots=True)
class Transaction:
    transaction_id: str
    customer_id: str
    card_number: str
    merchant_id: str
    merchant_name: str
    merchant_category: str
    amount: float
    currency: str
    transaction_type: str
    payment_channel: str
    device_id: str
    city: str
    country: str
    transaction_timestamp: str
    is_international: bool
    fraud_score: int
    fraud_reason: str
    status: str = "APPROVED"

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["amount"] = round(data["amount"], 2)
        return data


@dataclass(slots=True)
class StatsSnapshot:
    transactions_produced: int
    average_tps: float
    fraud_percentage: float
    runtime_seconds: float


# =========================================================================== #
# utils.py
# =========================================================================== #
def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def ensure_parent_dir(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)


def serialize_json(data: dict[str, Any]) -> str:
    return json.dumps(data, sort_keys=True, separators=(",", ":"))


def validate_json_payload(payload: dict[str, Any]) -> bool:
    try:
        json.dumps(payload)
        return True
    except (TypeError, ValueError):
        return False


def generate_id(prefix: str, index: int, width: int = 6) -> str:
    return f"{prefix}{index:0{width}d}"


def clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def weighted_choice(options: list[tuple[Any, float]]) -> Any:
    total = sum(weight for _, weight in options)
    rand = random.uniform(0, total)
    cumulative = 0.0
    for option, weight in options:
        cumulative += weight
        if rand <= cumulative:
            return option
    return options[-1][0]


# =========================================================================== #
# customer_generator.py
# =========================================================================== #
class CustomerGenerator:
    """Generate realistic customer records and persist them to CSV."""

    def __init__(self, total_customers: int, seed: int, output_path: Path) -> None:
        self.total_customers = total_customers
        self.seed = seed
        self.output_path = output_path
        self.fake = Faker("en_IN")
        self.random = random.Random(seed)
        self.np_rng = np.random.default_rng(seed)

    def generate(self) -> list[Customer]:
        customers: list[Customer] = []
        for index in range(1, self.total_customers + 1):
            customer = self._generate_customer(index)
            customers.append(customer)

        df = pd.DataFrame([customer.to_dict() for customer in customers])
        ensure_parent_dir(self.output_path)
        df.to_csv(self.output_path, index=False)
        return customers

    def _generate_customer(self, index: int) -> Customer:
        gender = self.random.choice(["Male", "Female", "Other"])
        first_name = self.fake.first_name_male() if gender == "Male" else self.fake.first_name_female()
        last_name = self.fake.last_name()
        city, state, country = self._pick_location(index)
        segment = self._pick_segment(index)
        annual_income = self._pick_income(segment)
        preferred_min, preferred_max = self._pick_spend_range(segment, annual_income)
        account_open_date = self.fake.date_between(start_date="-8y", end_date="today").isoformat()
        risk_score = min(100, max(5, int(self.np_rng.normal(loc=35, scale=18))))
        card_number = self._generate_card_number()
        card_type = self.random.choice(["Visa", "Mastercard", "RuPay", "Amex"])
        customer_id = generate_id("CUST", index, width=6)
        trusted_device_id = generate_id("DEV", index, width=4)

        return Customer(
            customer_id=customer_id,
            first_name=first_name,
            last_name=last_name,
            gender=gender,
            age=max(18, min(75, int(self.fake.random_int(min=18, max=75)))),
            city=city,
            state=state,
            country=country,
            annual_income=round(annual_income, 2),
            customer_segment=segment,
            account_open_date=account_open_date,
            risk_score=risk_score,
            preferred_spending_min=round(preferred_min, 2),
            preferred_spending_max=round(preferred_max, 2),
            preferred_city=city,
            preferred_country=country,
            trusted_device_id=trusted_device_id,
            card_number=card_number,
            card_type=card_type,
        )

    def _pick_location(self, index: int) -> tuple[str, str, str]:
        india_cities = [
            ("Delhi", "Delhi", "India"),
            ("Mumbai", "Maharashtra", "India"),
            ("Bengaluru", "Karnataka", "India"),
            ("Hyderabad", "Telangana", "India"),
            ("Chennai", "Tamil Nadu", "India"),
            ("Kolkata", "West Bengal", "India"),
            ("Pune", "Maharashtra", "India"),
            ("Ahmedabad", "Gujarat", "India"),
        ]
        if index % 10 == 0:
            international_locations = [
                ("London", "England", "United Kingdom"),
                ("Dubai", "Dubai", "UAE"),
                ("Singapore", "Singapore", "Singapore"),
                ("New York", "New York", "United States"),
            ]
            return self.random.choice(international_locations)
        return self.random.choice(india_cities)

    def _pick_segment(self, index: int) -> str:
        choices = ["Regular", "Gold", "Platinum", "Corporate"]
        weights = [0.60, 0.20, 0.10, 0.10]
        return self.random.choices(choices, weights=weights, k=1)[0]

    def _pick_income(self, segment: str) -> float:
        mapping = {
            "Regular": (250000, 900000),
            "Gold": (900000, 2500000),
            "Platinum": (2500000, 8000000),
            "Corporate": (1500000, 5000000),
        }
        low, high = mapping[segment]
        return self.random.uniform(low, high)

    def _pick_spend_range(self, segment: str, annual_income: float) -> tuple[float, float]:
        if segment == "Regular":
            return annual_income * 0.02, annual_income * 0.08
        if segment == "Gold":
            return annual_income * 0.05, annual_income * 0.15
        if segment == "Platinum":
            return annual_income * 0.08, annual_income * 0.22
        return annual_income * 0.1, annual_income * 0.3

    def _generate_card_number(self) -> str:
        digits = [self.random.randint(0, 9) for _ in range(15)]
        digits.insert(0, self.random.randint(4, 5))
        digits = digits[:15]
        total = 0
        parity = len(digits) % 2
        for index, digit in enumerate(digits):
            value = digit
            if index % 2 == parity:
                value *= 2
                if value > 9:
                    value -= 9
            total += value
        check_digit = (10 - (total % 10)) % 10
        return "".join(str(d) for d in digits) + str(check_digit)


# =========================================================================== #
# merchant_generator.py
# =========================================================================== #
class MerchantGenerator:
    """Generate realistic merchant records and persist them to CSV."""

    def __init__(self, total_merchants: int, seed: int, output_path: Path) -> None:
        self.total_merchants = total_merchants
        self.seed = seed
        self.output_path = output_path
        self.fake = Faker("en_IN")
        self.random = random.Random(seed)

    def generate(self) -> list[Merchant]:
        merchants: list[Merchant] = []
        categories = [
            "Grocery",
            "Fuel",
            "Restaurant",
            "Hotel",
            "Electronics",
            "Jewellery",
            "ATM",
            "Pharmacy",
            "Shopping",
            "Airline",
            "Entertainment",
            "Travel",
        ]
        for index in range(1, self.total_merchants + 1):
            category = categories[index % len(categories)]
            merchant_name = self._build_merchant_name(category, index)
            city, country = self._pick_location(index)
            risk = self._pick_risk(index)
            merchants.append(
                Merchant(
                    merchant_id=generate_id("MER", index, width=4),
                    merchant_name=merchant_name,
                    merchant_category=category,
                    city=city,
                    country=country,
                    merchant_risk=risk,
                    is_blacklisted=self._is_blacklisted(index),
                )
            )

        df = pd.DataFrame([merchant.to_dict() for merchant in merchants])
        ensure_parent_dir(self.output_path)
        df.to_csv(self.output_path, index=False)
        return merchants

    def _build_merchant_name(self, category: str, index: int) -> str:
        name_templates = {
            "Grocery": ["FreshMart", "Daily Needs", "Grocer Go", "City Pantry"],
            "Fuel": ["FastFuel", "Highway Gas", "PetroPoint", "FuelX"],
            "Restaurant": ["Bistro Hub", "Tasty Table", "Spice Avenue", "Cafe Delight"],
            "Hotel": ["Grand Stay", "Comfort Inn", "Skyline Hotel", "Holiday Lodge"],
            "Electronics": ["TechWorld", "Digital Hub", "Gadget Plaza", "ElectroMart"],
            "Jewellery": ["Sparkle Gold", "Royal Gems", "Diamond Lane", "LuxJewels"],
            "ATM": ["Bank ATM", "CashPoint", "Quick Cash", "Money Access"],
            "Pharmacy": ["MediCare", "HealthFirst", "Wellness Plus", "Pharma Express"],
            "Shopping": ["ShopSphere", "MarketPlace", "Mall Mart", "Retail City"],
            "Airline": ["SkyFly", "Orbit Air", "AirMetro", "FlightLink"],
            "Entertainment": ["FunZone", "Cinema City", "PlayLand", "EventHub"],
            "Travel": ["TripVista", "Globe Trek", "TravelEase", "WanderGo"],
        }
        base = name_templates.get(category, ["Merchant"])
        return f"{self.random.choice(base)} {index}"

    def _pick_location(self, index: int) -> tuple[str, str]:
        india_cities = [
            ("Delhi", "India"),
            ("Mumbai", "India"),
            ("Bengaluru", "India"),
            ("Hyderabad", "India"),
            ("Chennai", "India"),
            ("Kolkata", "India"),
            ("Pune", "India"),
            ("Ahmedabad", "India"),
            ("Jaipur", "India"),
            ("Lucknow", "India"),
        ]
        if index % 15 == 0:
            international = [
                ("London", "United Kingdom"),
                ("Dubai", "UAE"),
                ("Singapore", "Singapore"),
                ("New York", "United States"),
            ]
            return self.random.choice(international)
        return self.random.choice(india_cities)

    def _pick_risk(self, index: int) -> str:
        weights = {
            "LOW": 0.65,
            "MEDIUM": 0.25,
            "HIGH": 0.10,
        }
        return self.random.choices(
            list(weights.keys()),
            weights=list(weights.values()),
            k=1,
        )[0]

    def _is_blacklisted(self, index: int) -> bool:
        return index % 20 == 0


# =========================================================================== #
# fraud_engine.py
# =========================================================================== #
class FraudEngine:
    """Evaluate and score fraud risk for generated transactions."""

    def __init__(self, fraud_percentage: float, seed: int) -> None:
        self.fraud_percentage = fraud_percentage
        self.random = random.Random(seed)
        self.customer_history: dict[str, Deque[Transaction]] = {}
        self._reason_weights = {
            "HIGH_VALUE_TRANSACTION": 40,
            "IMPOSSIBLE_TRAVEL": 50,
            "NEW_DEVICE": 20,
            "HIGH_RISK_MERCHANT": 25,
            "BLACKLISTED_MERCHANT": 60,
            "INTERNATIONAL_TRANSACTION": 25,
            "VELOCITY_FRAUD": 45,
            "CARD_TESTING": 30,
        }

    def should_force_fraud(self) -> bool:
        return self.random.random() < self.fraud_percentage

    def evaluate(
        self,
        transaction: Transaction,
        customer: object,
        merchant: object,
        force_fraud: bool = False,
    ) -> tuple[int, str]:
        score = 0
        reasons: list[str] = []

        if transaction.amount > 100000:
            score += self._reason_weights["HIGH_VALUE_TRANSACTION"]
            reasons.append("HIGH_VALUE_TRANSACTION")

        previous = self._get_previous_transaction(transaction.customer_id)
        if (
            previous is not None
            and previous.city == "Delhi"
            and transaction.city == "London"
            and self._minutes_between(previous.transaction_timestamp, transaction.transaction_timestamp) <= 20
        ):
            score += self._reason_weights["IMPOSSIBLE_TRAVEL"]
            reasons.append("IMPOSSIBLE_TRAVEL")

        if transaction.device_id != customer.trusted_device_id:
            score += self._reason_weights["NEW_DEVICE"]
            reasons.append("NEW_DEVICE")

        if merchant.merchant_risk == "HIGH":
            score += self._reason_weights["HIGH_RISK_MERCHANT"]
            reasons.append("HIGH_RISK_MERCHANT")

        if merchant.is_blacklisted:
            score += self._reason_weights["BLACKLISTED_MERCHANT"]
            reasons.append("BLACKLISTED_MERCHANT")

        if transaction.is_international:
            score += self._reason_weights["INTERNATIONAL_TRANSACTION"]
            reasons.append("INTERNATIONAL_TRANSACTION")

        if self._is_velocity_fraud(transaction.customer_id):
            score += self._reason_weights["VELOCITY_FRAUD"]
            reasons.append("VELOCITY_FRAUD")

        if 5 <= transaction.amount <= 20 and self._is_card_testing(transaction.customer_id):
            score += self._reason_weights["CARD_TESTING"]
            reasons.append("CARD_TESTING")

        if force_fraud and not reasons:
            reason = self.random.choice(list(self._reason_weights.keys()))
            score += self._reason_weights[reason]
            reasons.append(reason)

        if force_fraud and reasons:
            # If we are forcing fraud, choose the highest-impact reason for the output.
            reasons = [max(reasons, key=lambda item: self._reason_weights[item])]
            score = min(100, max(score, self._reason_weights[reasons[0]]))

        score = min(100, score)
        reason = reasons[0] if reasons else "NORMAL"
        self._record_transaction(transaction)
        return score, reason

    def _record_transaction(self, transaction: Transaction) -> None:
        history = self.customer_history.setdefault(transaction.customer_id, deque(maxlen=50))
        history.append(transaction)

    def _get_previous_transaction(self, customer_id: str) -> Transaction | None:
        history = self.customer_history.get(customer_id)
        if not history:
            return None
        return history[-1]

    def _is_velocity_fraud(self, customer_id: str) -> bool:
        history = self.customer_history.get(customer_id, deque())
        cutoff = datetime.now().replace(tzinfo=None) - timedelta(seconds=30)
        recent = [txn for txn in history if self._parse_timestamp(txn.transaction_timestamp) >= cutoff]
        return len(recent) >= 5

    def _is_card_testing(self, customer_id: str) -> bool:
        history = self.customer_history.get(customer_id, deque())
        cutoff = datetime.now().replace(tzinfo=None) - timedelta(seconds=60)
        recent = [txn for txn in history if self._parse_timestamp(txn.transaction_timestamp) >= cutoff]
        return len(recent) >= 3

    def _minutes_between(self, first: str, second: str) -> float:
        first_dt = self._parse_timestamp(first)
        second_dt = self._parse_timestamp(second)
        return abs((second_dt - first_dt).total_seconds()) / 60

    @staticmethod
    def _parse_timestamp(value: str) -> datetime:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).replace(tzinfo=None)


# =========================================================================== #
# transaction_generator.py
# =========================================================================== #
class TransactionGenerator:
    """Generate realistic, profile-driven credit card transactions."""

    def __init__(
        self,
        customers: list[Customer],
        merchants: list[Merchant],
        fraud_engine: FraudEngine,
        random_seed: int,
        transactions_per_second: int,
    ) -> None:
        self.customers = customers
        self.merchants = merchants
        self.fraud_engine = fraud_engine
        self.random = random.Random(random_seed)
        self.np_rng = np.random.default_rng(random_seed)
        self.transactions_per_second = transactions_per_second
        self.transaction_counter = 0

    def generate_transaction(self) -> Transaction:
        customer = self._select_customer()
        merchant = self._select_merchant(customer)
        self.transaction_counter += 1
        transaction_id = generate_id("TXN", self.transaction_counter, width=7)
        amount = self._generate_amount(customer, merchant)
        is_international = self._is_international_transaction(customer, merchant)
        currency = self._choose_currency(is_international)
        transaction_type = self._choose_transaction_type(merchant)
        payment_channel = self._choose_payment_channel(transaction_type)
        device_id = self._choose_device_id(customer, merchant)
        transaction_timestamp = utc_now_iso()

        transaction = Transaction(
            transaction_id=transaction_id,
            customer_id=customer.customer_id,
            card_number=customer.card_number,
            merchant_id=merchant.merchant_id,
            merchant_name=merchant.merchant_name,
            merchant_category=merchant.merchant_category,
            amount=round(amount, 2),
            currency=currency,
            transaction_type=transaction_type,
            payment_channel=payment_channel,
            device_id=device_id,
            city=merchant.city,
            country=merchant.country,
            transaction_timestamp=transaction_timestamp,
            is_international=is_international,
            fraud_score=0,
            fraud_reason="NORMAL",
        )

        force_fraud = self.fraud_engine.should_force_fraud()
        fraud_score, fraud_reason = self.fraud_engine.evaluate(
            transaction=transaction,
            customer=customer,
            merchant=merchant,
            force_fraud=force_fraud,
        )
        transaction.fraud_score = fraud_score
        transaction.fraud_reason = fraud_reason
        return transaction

    def _generate_amount(self, customer: Customer, merchant: Merchant) -> float:
        min_spend = customer.preferred_spending_min
        max_spend = customer.preferred_spending_max
        if merchant.merchant_category in {"Hotel", "Airline", "Travel"}:
            amount = self.np_rng.uniform(max_spend * 0.6, max_spend * 1.8)
        elif merchant.merchant_category in {"Electronics", "Jewellery", "Shopping"}:
            amount = self.np_rng.uniform(min_spend * 0.8, max_spend * 1.2)
        elif merchant.merchant_category == "ATM":
            amount = self.np_rng.uniform(500, 5000)
        else:
            amount = self.np_rng.normal(loc=(min_spend + max_spend) / 2, scale=(max_spend - min_spend) / 5)
            amount = max(50, min(amount, max_spend * 2))
        return float(round(amount, 2))

    def _select_customer(self) -> Customer:
        return self.random.choice(self.customers)

    def _select_merchant(self, customer: Customer) -> Merchant:
        category_preferences = {
            "Regular": ["Grocery", "Restaurant", "Pharmacy", "Shopping"],
            "Gold": ["Restaurant", "Shopping", "Entertainment", "Travel"],
            "Platinum": ["Hotel", "Airline", "Jewellery", "Electronics"],
            "Corporate": ["Fuel", "Travel", "Restaurant", "Hotel"],
        }
        preferred_categories = category_preferences.get(customer.customer_segment, ["Shopping"])
        merchants_in_pref = [merchant for merchant in self.merchants if merchant.merchant_category in preferred_categories]
        return self.random.choice(merchants_in_pref)

    def _is_international_transaction(self, customer: Customer, merchant: Merchant) -> bool:
        travel_flag = customer.country != merchant.country and self.random.random() < 0.3
        return travel_flag or merchant.country != customer.preferred_country

    def _choose_currency(self, is_international: bool) -> str:
        if is_international and self.random.random() < 0.5:
            return self.random.choice(["USD", "EUR"])
        return "INR"

    def _choose_transaction_type(self, merchant: Merchant) -> str:
        if merchant.merchant_category == "ATM":
            return "ATM"
        if merchant.merchant_category in {"Shopping", "Electronics", "Grocery", "Pharmacy", "Restaurant"}:
            return self.random.choice(["PURCHASE", "ONLINE"])
        return "PURCHASE"

    def _choose_payment_channel(self, transaction_type: str) -> str:
        if transaction_type == "ATM":
            return "ATM"
        return self.random.choice(["POS", "MOBILE_APP", "INTERNET_BANKING"])

    def _choose_device_id(self, customer: Customer, merchant: Merchant) -> str:
        if self.random.random() < 0.15:
            return f"DEV{self.random.randint(1000, 9999)}"
        return customer.trusted_device_id


# =========================================================================== #
# producer_*.py  (normal / fraud transaction / fraud card)
# =========================================================================== #
class DryRunProducer:
    """Optional stand-in for Kafka (--dry-run): prints instead of sending."""

    def produce(self, topic, key=None, value=None, **kwargs) -> None:
        print(f"[dry-run] topic={topic} key={key} value={value}")

    def poll(self, timeout: float = 0) -> int:
        return 0

    def flush(self, timeout: float = 10) -> int:
        return 0


def _build_payload(txn) -> dict:
    payload = txn.to_dict()
    payload.pop("fraud_score", None)
    payload.pop("fraud_reason", None)
    return payload


def _prepare_transaction(txn, mode: str):
    if mode == "normal":
        txn.transaction_id = f"TXN{random.randint(100000, 999999)}"
        txn.amount = round(random.uniform(1.0, 99999.99), 2)
    elif mode == "fraud":
        txn.transaction_id = f"TXF{random.randint(100000, 999999)}"
        txn.amount = round(max(float(txn.amount), 100001.0), 2)
    elif mode == "card":
        txn.transaction_id = f"TXF{random.randint(100000, 999999)}"
        txn.amount = round(random.uniform(1.0, 99999.99), 2)
        txn.card_number = CARD_NUMBER
    return txn


# client.id used by each of the three original producer files
_CLIENT_IDS = {
    "normal": "credit-card-stream-simulator-normal",
    "fraud": "credit-card-stream-simulator-fraud",
    "card": "credit-card-stream-simulator-fraud-card",
}


def _create_producer(settings: Settings, mode: str, dry_run: bool = False):
    if dry_run:
        return DryRunProducer()
    from confluent_kafka import Producer

    config = {
        "bootstrap.servers": settings.bootstrap_servers,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": settings.api_key,
        "sasl.password": settings.api_secret,
        "client.id": _CLIENT_IDS[mode],
        "acks": "all",
        "retries": 5,
        "retry.backoff.ms": 500,
        "enable.idempotence": True,
    }
    return Producer(config)


def run_producer(mode: str, dry_run: bool = False) -> None:
    settings = load_settings(require_kafka=not dry_run)

    if mode == "normal":
        # Create a copy of settings with fraud disabled
        settings = Settings(
            bootstrap_servers=settings.bootstrap_servers,
            api_key=settings.api_key,
            api_secret=settings.api_secret,
            topic_name=settings.topic_name,
            transactions_per_second=settings.transactions_per_second,
            fraud_percentage=0.0,
            total_customers=settings.total_customers,
            total_merchants=settings.total_merchants,
            random_seed=settings.random_seed,
            base_dir=settings.base_dir,
        )

    producer = _create_producer(settings, mode, dry_run)

    data_dir = settings.base_dir / "data"
    customers = CustomerGenerator(
        total_customers=settings.total_customers,
        seed=settings.random_seed,
        output_path=data_dir / "customers.csv",
    ).generate()
    merchants = MerchantGenerator(
        total_merchants=settings.total_merchants,
        seed=settings.random_seed,
        output_path=data_dir / "merchants.csv",
    ).generate()

    fraud_engine = FraudEngine(fraud_percentage=settings.fraud_percentage, seed=settings.random_seed)
    txn_gen = TransactionGenerator(
        customers=customers,
        merchants=merchants,
        fraud_engine=fraud_engine,
        random_seed=settings.random_seed,
        transactions_per_second=settings.transactions_per_second,
    )

    running = True

    def _handle_signal(sig, frame):
        nonlocal running
        logger.warning("Received signal %s. Stopping.", sig)
        running = False

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    try:
        if mode == "normal":
            logger.info("Starting normal producer for topic=%s", settings.topic_name)
            while running:
                txn = _prepare_transaction(txn_gen.generate_transaction(), mode)
                payload = _build_payload(txn)
                if not validate_json_payload(payload):
                    logger.error("Invalid payload generated; skipping")
                    continue

                producer.produce(
                    settings.topic_name,
                    key=txn.transaction_id,
                    value=json.dumps(payload),
                )
                producer.poll(0)
                logger.info("Produced %s | Amount=%.2f ", txn.transaction_id, txn.amount)
                time.sleep(1 / settings.transactions_per_second)
        else:
            # fraud / card: send exactly one message, as the original files did
            if mode == "fraud":
                logger.info("Starting fraud producer for topic=%s", settings.topic_name)
            else:
                logger.info("Starting fraud-card producer for topic=%s", settings.topic_name)
            if not running:
                return

            txn = _prepare_transaction(txn_gen.generate_transaction(), mode)
            payload = _build_payload(txn)
            if not validate_json_payload(payload):
                logger.error("Invalid payload generated; skipping")
                return

            producer.produce(
                settings.topic_name,
                key=txn.transaction_id,
                value=json.dumps(payload),
            )
            producer.poll(0)
            if mode == "fraud":
                logger.info("Produced %s | Amount=%.2f", txn.transaction_id, txn.amount)
            else:
                logger.info(
                    "Produced %s | Amount=%.2f | Card=%s", txn.transaction_id, txn.amount, txn.card_number
                )

    except KeyboardInterrupt:
        logger.info("Interrupted by user; shutting down.")
    finally:
        logger.info("Flushing producer and exiting.")
        producer.flush(timeout=10)


# =========================================================================== #
# consumer.py
# =========================================================================== #
def run_consumer() -> None:
    from confluent_kafka import Consumer, KafkaError

    settings = load_settings()
    consumer = Consumer(
        {
            "bootstrap.servers": settings.bootstrap_servers,
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": settings.api_key,
            "sasl.password": settings.api_secret,
            "group.id": "credit-card-simulator-consumer-group",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )

    try:
        consumer.subscribe([settings.topic_name])
        logger.info("Listening for messages on topic=%s", settings.topic_name)

        while True:
            message = consumer.poll(timeout=1.0)
            if message is None:
                continue
            if message.error():
                # (original referenced KafkaException._PARTITION_EOF, which does not exist)
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Consumer error: %s", message.error())
                continue

            payload = json.loads(message.value().decode("utf-8"))
            print(json.dumps(payload, indent=2, sort_keys=True))
            print("-" * 80)
    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received. Shutting down consumer.")
    finally:
        consumer.close()


# =========================================================================== #
# update_csv_email.py
# =========================================================================== #
def update_csv_email(base_dir: Path | None = None) -> None:
    root = base_dir or Path(__file__).resolve().parent
    files = [
        root / "data" / "customers.csv",
        root / "data" / "merchants.csv",
    ]

    for path in files:
        with path.open("r", newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            fieldnames = reader.fieldnames + ["email"]
            rows = list(reader)

        for row in rows:
            row["email"] = CSV_EMAIL

        with path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)

        print(f"Updated {path} with {len(rows)} rows; header={fieldnames}")


# =========================================================================== #
# entry point
# =========================================================================== #
def main() -> None:
    parser = argparse.ArgumentParser(description="Credit card transaction simulator")
    parser.add_argument(
        "--mode",
        choices=["normal", "fraud", "card", "consume"],
        default="normal",
        help="normal (default): continuous stream | fraud: one txn > 100000 | "
        "card: one txn with the fixed test card | consume: read the topic",
    )
    parser.add_argument("--update-email", action="store_true",
                        help="add the email column to data/customers.csv and data/merchants.csv, then exit")
    parser.add_argument("--dry-run", action="store_true",
                        help="print messages instead of sending them to Kafka")
    args = parser.parse_args()

    if args.update_email:
        update_csv_email()
    elif args.mode == "consume":
        run_consumer()
    else:
        run_producer(args.mode, dry_run=args.dry_run)


if __name__ == "__main__":
    main()