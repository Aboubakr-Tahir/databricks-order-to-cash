
import logging
import random
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

import yaml
from faker import Faker
from psycopg import sql

from src.data_generator.database import get_connection


ROOT_DIR = Path(__file__).resolve().parents[2]

with open(ROOT_DIR / "configs/generator.yaml") as file:
    CONFIG = yaml.safe_load(file)

SEED = CONFIG["seed"]
CURRENCY = CONFIG["currency"]

random.seed(SEED)

fake = Faker("fr_FR")
fake.seed_instance(SEED)

START_DATE = date.fromisoformat(
    CONFIG["historical"]["start_date"]
)

END_DATE = date.fromisoformat(
    CONFIG["historical"]["end_date"]
)

CITIES = [
    "Casablanca",
    "Rabat",
    "Tanger",
    "Marrakech",
    "Agadir",
    "Fes",
    "Kenitra",
    "Meknes",
]

INDUSTRIES = [
    "Automotive",
    "Manufacturing",
    "Energy",
    "Construction",
    "Logistics",
    "Electronics",
]

PRODUCT_CATEGORIES = {
    "Electrical": [
        "Industrial Motor",
        "Circuit Breaker",
        "Transformer",
    ],
    "Automation": [
        "PLC Controller",
        "Industrial Robot",
        "Control Panel",
    ],
    "Sensors": [
        "Temperature Sensor",
        "Pressure Sensor",
        "Proximity Sensor",
    ],
    "Hydraulics": [
        "Hydraulic Pump",
        "Hydraulic Valve",
        "Hydraulic Cylinder",
    ],
    "Mechanical": [
        "Bearing",
        "Gearbox",
        "Industrial Shaft",
    ],
}

TABLES = [
    "crm.accounts",
    "crm.opportunities",
    "erp.customers",
    "erp.products",
    "erp.sales_orders",
    "erp.sales_order_lines",
    "erp.deliveries",
    "erp.delivery_lines",
    "sap.customers",
    "sap.invoices",
    "sap.invoice_lines",
    "sap.payments",
    "sap.payment_allocations",
]

DATA = {table: [] for table in TABLES}
COUNTERS = defaultdict(int)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)

def make_id(prefix):
    COUNTERS[prefix] += 1
    return f"{prefix}-{COUNTERS[prefix]:07d}"


def money(value):
    return Decimal(str(value)).quantize(
        Decimal("0.01"),
        rounding=ROUND_HALF_UP,
    )


def random_date(start, end):
    return start + timedelta(
        days=random.randint(0, (end - start).days)
    )


def timestamp(day):
    return datetime(
        day.year,
        day.month,
        day.day,
        12,
        0,
        tzinfo=timezone.utc,
    )


def audit_fields(created, updated=None):
    return {
        "created_at": timestamp(created),
        "updated_at": timestamp(updated or created),
    }


def add_record(table, record):
    DATA[table].append(record)
    return record


def calculate_amount(quantity, price, discount):
    return money(
        quantity * price *
        (1 - Decimal(discount) / 100)
    )


def validate_config():
    crm = CONFIG["crm"]
    erp = CONFIG["erp"]
    sap = CONFIG["sap"]

    assert START_DATE <= END_DATE

    assert abs(
        crm["win_rate"]
        + crm["loss_rate"]
        + crm["open_rate"]
        - 1
    ) < 1e-9

    assert abs(
        sap["payment_on_time_rate"]
        + sap["payment_late_rate"]
        + sap["partial_payment_rate"]
        + sap["unpaid_rate"]
        - 1
    ) < 1e-9

    assert (
        erp["partial_delivery_rate"]
        + erp["undelivered_rate"]
        <= 1
    )

    assert all(
        value > 0
        for value in CONFIG["volumes"].values()
    )

    assert (
        1 <= erp["min_order_lines"]
        <= erp["max_order_lines"]
    )

    for section in (crm, erp, sap):
        for key, value in section.items():
            if key.endswith("_rate"):
                assert 0 <= value <= 1


# =====================================================
# 1. CRM ACCOUNTS
# =====================================================

def generate_accounts():

    for _ in range(CONFIG["volumes"]["customers"]):

        account_id = make_id("CRM")

        created = random_date(
            START_DATE,
            START_DATE + (END_DATE - START_DATE) // 2,
        )

        add_record("crm.accounts", {
            "account_id": account_id,
            "account_name": fake.company(),
            "tax_id": make_id("TAX"),
            "industry": random.choice(INDUSTRIES),
            "customer_segment": random.choice(
                ["SME", "MID_MARKET", "ENTERPRISE"]
            ),
            "email": fake.company_email(),
            "city": random.choice(CITIES),
            "country": "MA",
            "status": "ACTIVE",
            **audit_fields(created),
        })

    logger.info("CRM accounts generated")


# =====================================================
# 2. ERP PRODUCTS
# =====================================================

def generate_products():

    for _ in range(CONFIG["volumes"]["products"]):

        category = random.choice(
            list(PRODUCT_CATEGORIES)
        )

        product_name = random.choice(
            PRODUCT_CATEGORIES[category]
        )

        cost = money(random.randint(100, 15000))

        margin = Decimal(
            random.randint(15, 50)
        ) / 100

        price = money(cost / (1 - margin))

        product_id = make_id("PRD")

        add_record("erp.products", {
            "product_id": product_id,
            "sku": make_id("SKU"),
            "product_name": (
                f"{product_name} {product_id}"
            ),
            "category": category,
            "subcategory": product_name,
            "unit_cost": cost,
            "list_price": price,
            "currency": CURRENCY,
            "status": "ACTIVE",
            **audit_fields(START_DATE),
        })

    logger.info("ERP products generated")


# =====================================================
# 3. CRM OPPORTUNITIES
# =====================================================

def generate_opportunities():

    cfg = CONFIG["crm"]

    for _ in range(CONFIG["volumes"]["opportunities"]):

        account = random.choice(
            DATA["crm.accounts"]
        )

        created = random_date(
            account["created_at"].date(),
            END_DATE,
        )

        outcome = random.choices(
            ["WON", "LOST", "OPEN"],
            weights=[
                cfg["win_rate"],
                cfg["loss_rate"],
                cfg["open_rate"],
            ],
            k=1,
        )[0]

        expected_close = created + timedelta(
            days=random.randint(7, 90)
        )

        actual_close = None
        updated = created

        if outcome != "OPEN":

            proposed_close = created + timedelta(
                days=random.randint(3, 60)
            )

            if proposed_close <= END_DATE:
                actual_close = proposed_close
                updated = actual_close
            else:
                outcome = "OPEN"

        if outcome == "WON":
            stage = "CLOSED_WON"
            probability = 100

        elif outcome == "LOST":
            stage = "CLOSED_LOST"
            probability = 0

        else:
            stage, probability = random.choice([
                ("PROSPECTING", 10),
                ("QUALIFICATION", 25),
                ("PROPOSAL", 50),
                ("NEGOTIATION", 80),
            ])

        add_record("crm.opportunities", {
            "opportunity_id": make_id("OPP"),
            "account_id": account["account_id"],
            "opportunity_name": (
                f"Equipment purchase - "
                f"{account['account_name']}"
            ),
            "estimated_amount": money(
                random.randint(10000, 500000)
            ),
            "currency": CURRENCY,
            "stage": stage,
            "probability": probability,
            "expected_close_date": expected_close,
            "actual_close_date": actual_close,
            **audit_fields(created, updated),
        })

    logger.info("CRM opportunities generated")


# =====================================================
# 4. ERP CUSTOMERS
# =====================================================

def get_erp_customer(account, created, customer_map):

    account_id = account["account_id"]

    if account_id in customer_map:
        return customer_map[account_id]

    customer = add_record("erp.customers", {
        "customer_id": make_id("ERP"),
        "crm_account_id": account_id,
        "customer_name": account["account_name"],
        "tax_id": account["tax_id"],
        "email": account["email"],
        "phone": fake.phone_number()[:30],
        "address": fake.street_address(),
        "city": account["city"],
        "country": account["country"],
        "payment_terms_days": random.choice(
            [15, 30, 45, 60]
        ),
        "status": "ACTIVE",
        **audit_fields(created),
    })

    customer_map[account_id] = customer

    return customer


# =====================================================
# 5 & 6. ERP ORDERS AND ORDER LINES
# =====================================================

def create_order(customer, opportunity, order_day):

    cfg = CONFIG["erp"]

    order = add_record("erp.sales_orders", {
        "order_id": make_id("SO"),
        "customer_id": customer["customer_id"],
        "crm_opportunity_id": (
            opportunity["opportunity_id"]
            if opportunity else None
        ),
        "order_date": timestamp(order_day),
        "expected_delivery_date": (
            order_day + timedelta(
                days=random.randint(5, 20)
            )
        ),
        "status": "CONFIRMED",
        "currency": CURRENCY,
        "total_amount": money(0),
        **audit_fields(order_day),
    })

    number_of_lines = random.randint(
        cfg["min_order_lines"],
        cfg["max_order_lines"],
    )

    products = random.choices(
        DATA["erp.products"],
        k=number_of_lines,
    )

    budget = (
        opportunity["estimated_amount"]
        if opportunity
        else money(random.randint(5000, 100000))
    )

    budget_per_line = budget / number_of_lines

    for product in products:

        price = product["list_price"]

        quantity = max(
            1,
            int(
                budget_per_line
                / price
                * Decimal(
                    random.randint(80, 120)
                ) / 100
            ),
        )

        discount = money(
            random.choice([0, 0, 5, 10, 15, 20])
        )

        amount = calculate_amount(
            quantity,
            price,
            discount,
        )

        add_record("erp.sales_order_lines", {
            "order_line_id": make_id("OL"),
            "order_id": order["order_id"],
            "product_id": product["product_id"],
            "quantity": quantity,
            "unit_price": price,
            "unit_cost": product["unit_cost"],
            "discount_pct": discount,
            "line_amount": amount,
            **audit_fields(order_day),
        })

        order["total_amount"] += amount

    return order


def generate_orders():

    accounts = {
        a["account_id"]: a
        for a in DATA["crm.accounts"]
    }

    customer_map = {}

    won_opportunities = sorted(
        [
            o for o in DATA["crm.opportunities"]
            if o["stage"] == "CLOSED_WON"
        ],
        key=lambda o: o["actual_close_date"],
    )

    planned_orders = []

    for opportunity in won_opportunities:

        order_day = (
            opportunity["actual_close_date"]
            + timedelta(days=random.randint(1, 5))
        )

        if order_day > END_DATE:
            continue

        planned_orders.append((
            order_day,
            accounts[opportunity["account_id"]],
            opportunity,
        ))

    rate = CONFIG["erp"]["direct_order_rate"]

    direct_count = int(
        len(planned_orders) * rate / (1 - rate)
    ) if rate < 1 else 0

    for _ in range(direct_count):

        account = random.choice(
            DATA["crm.accounts"]
        )

        order_day = random_date(
            account["created_at"].date(),
            END_DATE,
        )

        planned_orders.append(
            (order_day, account, None)
        )

    # Process chronologically so customers exist
    # before their first order.

    planned_orders.sort(key=lambda item: item[0])

    for order_day, account, opportunity in planned_orders:

        customer = get_erp_customer(
            account,
            order_day,
            customer_map,
        )

        create_order(
            customer,
            opportunity,
            order_day,
        )

    logger.info("ERP customers and orders generated")


# =====================================================
# 7 & 8. ERP DELIVERIES AND DELIVERY LINES
# =====================================================

def generate_deliveries():

    cfg = CONFIG["erp"]

    lines_by_order = defaultdict(list)

    for line in DATA["erp.sales_order_lines"]:
        lines_by_order[line["order_id"]].append(line)

    for order in DATA["erp.sales_orders"]:

        order_day = order["order_date"].date()

        scenario = random.random()

        if scenario < cfg["undelivered_rate"]:
            continue

        split = (
            scenario
            < cfg["undelivered_rate"]
            + cfg["partial_delivery_rate"]
        )

        lines = lines_by_order[order["order_id"]]

        shipment_plans = [[], []] if split else [[]]

        for line in lines:

            quantity = line["quantity"]

            if split and quantity > 1:

                first = random.randint(
                    1, quantity - 1
                )

                shipment_plans[0].append(
                    (line, first)
                )

                shipment_plans[1].append(
                    (line, quantity - first)
                )

            elif split:

                shipment_plans[
                    random.randint(0, 1)
                ].append((line, quantity))

            else:
                shipment_plans[0].append(
                    (line, quantity)
                )

        delivered_total = 0
        ordered_total = sum(
            line["quantity"] for line in lines
        )

        latest_update = order_day

        for index, shipment in enumerate(shipment_plans):

            if not shipment:
                continue

            scheduled = (
                order["expected_delivery_date"]
                + timedelta(days=index * 7)
            )

            late = (
                random.random()
                < cfg["late_delivery_rate"]
            )

            delivered_day = scheduled + timedelta(
                days=random.randint(1, 10)
                if late else 0
            )

            shipped_day = max(
                order_day,
                delivered_day - timedelta(
                    days=random.randint(1, 3)
                ),
            )

            if shipped_day > END_DATE:
                continue

            delivered = delivered_day <= END_DATE

            delivery = add_record("erp.deliveries", {
                "delivery_id": make_id("DEL"),
                "order_id": order["order_id"],
                "warehouse_code": random.choice([
                    "WH-CASA-01",
                    "WH-RABAT-01",
                    "WH-TANGER-01",
                ]),
                "scheduled_date": scheduled,
                "shipped_at": timestamp(shipped_day),
                "delivered_at": (
                    timestamp(delivered_day)
                    if delivered else None
                ),
                "status": (
                    "DELIVERED" if delivered
                    else "SHIPPED"
                ),
                "carrier": random.choice([
                    "DHL",
                    "Aramex",
                    "Internal Fleet",
                ]),
                "tracking_number": make_id("TRK"),
                **audit_fields(
                    shipped_day,
                    delivered_day if delivered
                    else shipped_day,
                ),
            })

            for line, quantity in shipment:

                add_record("erp.delivery_lines", {
                    "delivery_line_id": make_id("DL"),
                    "delivery_id": delivery["delivery_id"],
                    "order_line_id": line["order_line_id"],
                    "quantity_shipped": quantity,
                    "quantity_delivered": (
                        quantity if delivered else 0
                    ),
                    **audit_fields(
                        shipped_day,
                        delivered_day if delivered
                        else shipped_day,
                    ),
                })

                if delivered:
                    delivered_total += quantity

            latest_update = max(
                latest_update,
                delivered_day if delivered
                else shipped_day,
            )

        if delivered_total == ordered_total:
            order["status"] = "DELIVERED"

        elif delivered_total > 0:
            order["status"] = "PARTIALLY_DELIVERED"

        order["updated_at"] = timestamp(latest_update)

    logger.info("ERP deliveries generated")


# =====================================================
# 9. SAP CUSTOMERS
# =====================================================

def get_sap_customer(erp_customer, created, customer_map):

    erp_id = erp_customer["customer_id"]

    if erp_id in customer_map:
        return customer_map[erp_id]

    customer = add_record("sap.customers", {
        "customer_id": make_id("SAP"),
        "erp_customer_id": erp_id,
        "legal_name": (
            erp_customer["customer_name"] + " SARL"
        )[:255],
        "tax_id": erp_customer["tax_id"],
        "billing_address": erp_customer["address"],
        "city": erp_customer["city"],
        "country": erp_customer["country"],
        "payment_terms_days": (
            erp_customer["payment_terms_days"]
        ),
        "credit_limit": money(
            random.randint(100000, 2000000)
        ),
        "currency": CURRENCY,
        "status": "ACTIVE",
        **audit_fields(created),
    })

    customer_map[erp_id] = customer

    return customer


# =====================================================
# 10 & 11. SAP INVOICES AND INVOICE LINES
# =====================================================

def generate_invoices():

    orders = {
        o["order_id"]: o
        for o in DATA["erp.sales_orders"]
    }

    order_lines = {
        line["order_line_id"]: line
        for line in DATA["erp.sales_order_lines"]
    }

    erp_customers = {
        c["customer_id"]: c
        for c in DATA["erp.customers"]
    }

    lines_by_delivery = defaultdict(list)

    for line in DATA["erp.delivery_lines"]:
        lines_by_delivery[
            line["delivery_id"]
        ].append(line)

    customer_map = {}

    invoice_plans = []

    for delivery in DATA["erp.deliveries"]:

        if delivery["status"] != "DELIVERED":
            continue

        if (
            random.random()
            < CONFIG["erp"]["unbilled_rate"]
        ):
            continue

        invoice_day = (
            delivery["delivered_at"].date()
            + timedelta(days=random.randint(0, 5))
        )

        if invoice_day > END_DATE:
            continue

        invoice_plans.append(
            (invoice_day, delivery)
        )

    invoice_plans.sort(key=lambda item: item[0])

    for invoice_day, delivery in invoice_plans:

        order = orders[delivery["order_id"]]

        erp_customer = erp_customers[
            order["customer_id"]
        ]

        customer = get_sap_customer(
            erp_customer,
            invoice_day,
            customer_map,
        )

        invoice = add_record("sap.invoices", {
            "invoice_id": make_id("INV"),
            "customer_id": customer["customer_id"],
            "erp_order_id": order["order_id"],
            "invoice_date": invoice_day,
            "due_date": invoice_day + timedelta(
                days=customer["payment_terms_days"]
            ),
            "currency": CURRENCY,
            "total_amount": money(0),
            "status": "OPEN",
            **audit_fields(invoice_day),
        })

        for delivery_line in lines_by_delivery[
            delivery["delivery_id"]
        ]:

            order_line = order_lines[
                delivery_line["order_line_id"]
            ]

            quantity = delivery_line[
                "quantity_delivered"
            ]

            if quantity == 0:
                continue

            amount = calculate_amount(
                quantity,
                order_line["unit_price"],
                order_line["discount_pct"],
            )

            add_record("sap.invoice_lines", {
                "invoice_line_id": make_id("IL"),
                "invoice_id": invoice["invoice_id"],
                "erp_order_line_id": (
                    order_line["order_line_id"]
                ),
                "erp_delivery_line_id": (
                    delivery_line["delivery_line_id"]
                ),
                "quantity": quantity,
                "unit_price": order_line["unit_price"],
                "discount_pct": order_line["discount_pct"],
                "line_amount": amount,
                **audit_fields(invoice_day),
            })

            invoice["total_amount"] += amount

    logger.info("SAP customers and invoices generated")


# =====================================================
# 12 & 13. SAP PAYMENTS AND ALLOCATIONS
# =====================================================

def create_payment(customer_id, payment_day, allocations):

    total = sum(
        amount for _, amount in allocations
    )

    payment = add_record("sap.payments", {
        "payment_id": make_id("PAY"),
        "customer_id": customer_id,
        "payment_date": payment_day,
        "amount": money(total),
        "currency": CURRENCY,
        "payment_method": "BANK_TRANSFER",
        "payment_reference": make_id("REF"),
        "status": "CONFIRMED",
        **audit_fields(payment_day),
    })

    for invoice, amount in allocations:

        add_record("sap.payment_allocations", {
            "allocation_id": make_id("ALC"),
            "payment_id": payment["payment_id"],
            "invoice_id": invoice["invoice_id"],
            "allocated_amount": money(amount),
            "allocation_date": payment_day,
            **audit_fields(payment_day),
        })


def generate_payments():

    cfg = CONFIG["sap"]

    payment_plans = defaultdict(list)

    for invoice in DATA["sap.invoices"]:

        scenario = random.choices(
            ["ON_TIME", "LATE", "PARTIAL", "UNPAID"],
            weights=[
                cfg["payment_on_time_rate"],
                cfg["payment_late_rate"],
                cfg["partial_payment_rate"],
                cfg["unpaid_rate"],
            ],
            k=1,
        )[0]

        if scenario == "UNPAID":
            continue

        invoice_day = invoice["invoice_date"]
        due_day = invoice["due_date"]
        total = invoice["total_amount"]

        if total <= 0:
            continue

        if scenario == "ON_TIME":

            payment_day = random_date(
                invoice_day,
                due_day,
            )

            plans = [(payment_day, total)]

        elif scenario == "LATE":

            payment_day = due_day + timedelta(
                days=random.randint(1, 45)
            )

            plans = [(payment_day, total)]

        else:

            payment_day = random_date(
                invoice_day,
                due_day,
            )

            partial_amount = money(
                total * Decimal(
                    random.randint(20, 70)
                ) / 100
            )

            plans = [(payment_day, partial_amount)]

        for payment_day, amount in plans:

            if payment_day > END_DATE or amount <= 0:
                continue

            # Combine payments made by the same
            # customer on the same day.

            key = (
                invoice["customer_id"],
                payment_day,
            )

            payment_plans[key].append(
                (invoice, amount)
            )

    for (customer_id, payment_day), allocations in sorted(
        payment_plans.items(),
        key=lambda item: item[0][1],
    ):

        create_payment(
            customer_id,
            payment_day,
            allocations,
        )

    paid_by_invoice = defaultdict(Decimal)
    latest_payment = {}

    for allocation in DATA["sap.payment_allocations"]:

        invoice_id = allocation["invoice_id"]

        paid_by_invoice[invoice_id] += (
            allocation["allocated_amount"]
        )

        latest_payment[invoice_id] = max(
            latest_payment.get(
                invoice_id, START_DATE
            ),
            allocation["allocation_date"],
        )

    for invoice in DATA["sap.invoices"]:

        invoice_id = invoice["invoice_id"]

        paid = paid_by_invoice[invoice_id]

        if paid >= invoice["total_amount"] and paid > 0:
            invoice["status"] = "PAID"

        elif paid > 0:
            invoice["status"] = "PARTIALLY_PAID"

        if paid > 0:
            invoice["updated_at"] = timestamp(
                latest_payment[invoice_id]
            )

    logger.info("SAP payments and allocations generated")


# =====================================================
# DATA QUALITY VALIDATION
# =====================================================

def validate_data():

    # Sales order header versus order lines.

    order_totals = defaultdict(Decimal)

    for line in DATA["erp.sales_order_lines"]:
        order_totals[line["order_id"]] += (
            line["line_amount"]
        )

    for order in DATA["erp.sales_orders"]:
        assert order["total_amount"] == (
            order_totals[order["order_id"]]
        )

    # Delivered quantities cannot exceed ordered.

    delivered = defaultdict(int)

    for line in DATA["erp.delivery_lines"]:
        delivered[line["order_line_id"]] += (
            line["quantity_delivered"]
        )

    for line in DATA["erp.sales_order_lines"]:
        assert delivered[line["order_line_id"]] <= (
            line["quantity"]
        )

    # Invoiced quantities cannot exceed delivered.

    invoiced = defaultdict(int)

    for line in DATA["sap.invoice_lines"]:
        invoiced[line["erp_delivery_line_id"]] += (
            line["quantity"]
        )

    for line in DATA["erp.delivery_lines"]:
        assert invoiced[line["delivery_line_id"]] <= (
            line["quantity_delivered"]
        )

    # Invoice header versus invoice lines.

    invoice_totals = defaultdict(Decimal)

    for line in DATA["sap.invoice_lines"]:
        invoice_totals[line["invoice_id"]] += (
            line["line_amount"]
        )

    for invoice in DATA["sap.invoices"]:
        assert invoice["total_amount"] == (
            invoice_totals[invoice["invoice_id"]]
        )

    # Validate payment allocations.

    allocated_by_payment = defaultdict(Decimal)
    allocated_by_invoice = defaultdict(Decimal)

    for allocation in DATA["sap.payment_allocations"]:

        amount = allocation["allocated_amount"]

        allocated_by_payment[
            allocation["payment_id"]
        ] += amount

        allocated_by_invoice[
            allocation["invoice_id"]
        ] += amount

    for payment in DATA["sap.payments"]:
        assert allocated_by_payment[
            payment["payment_id"]
        ] == payment["amount"]

    for invoice in DATA["sap.invoices"]:
        assert allocated_by_invoice[
            invoice["invoice_id"]
        ] <= invoice["total_amount"]

    # Validate historical audit timestamps.

    for table, records in DATA.items():

        for record in records:

            assert (
                record["created_at"]
                <= record["updated_at"]
            ), table

            assert (
                record["updated_at"].date()
                <= END_DATE
            ), table

    logger.info("All generator validation checks passed")


# =====================================================
# POSTGRESQL LOADING
# =====================================================

def load_data():

    with get_connection() as conn:

        with conn.cursor() as cur:

            # Prevent concurrent generation runs.

            cur.execute(
                "SELECT pg_advisory_xact_lock(42001)"
            )

            # Prevent accidental duplicate loading.

            for table in TABLES:

                schema, name = table.split(".")

                cur.execute(
                    sql.SQL(
                        "SELECT EXISTS "
                        "(SELECT 1 FROM {})"
                    ).format(
                        sql.Identifier(schema, name)
                    )
                )

                if cur.fetchone()[0]:
                    raise RuntimeError(
                        f"{table} is not empty. "
                        "Historical loading aborted."
                    )

            # Insert tables in dependency order.

            for table in TABLES:

                records = DATA[table]

                if not records:
                    continue

                schema, name = table.split(".")

                columns = list(records[0].keys())

                query = sql.SQL(
                    "COPY {} ({}) FROM STDIN"
                ).format(
                    sql.Identifier(schema, name),
                    sql.SQL(", ").join(
                        map(sql.Identifier, columns)
                    ),
                )

                with cur.copy(query) as copy:

                    for record in records:

                        copy.write_row([
                            record[column]
                            for column in columns
                        ])

                logger.info(
                    "Loaded %-28s %s rows",
                    table,
                    len(records),
                )

    logger.info("Historical transaction committed")


# =====================================================
# MAIN ENTRY POINT
# =====================================================

def main():

    validate_config()

    logger.info("Starting historical data generation")

    generate_accounts()
    generate_products()
    generate_opportunities()
    generate_orders()
    generate_deliveries()
    generate_invoices()
    generate_payments()

    validate_data()

    load_data()

    print("\n" + "=" * 55)
    print("HISTORICAL DATA GENERATION COMPLETE")
    print("=" * 55)

    total_rows = 0

    for table in TABLES:

        count = len(DATA[table])
        total_rows += count

        print(f"{table:<30} {count:>10,}")

    print("-" * 55)
    print(f"{'TOTAL':<30} {total_rows:>10,}")


if __name__ == "__main__":
    main()
