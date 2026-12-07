
import random
from uuid import uuid4

from faker import Faker

from src.data_generator.database import get_connection


fake = Faker("fr_FR")
random.seed(42)

#we'll insert 20 new CRM accounts, update 10 existing accounts and update 5 product prices.

def simulate_changes():

    with get_connection() as conn:
        with conn.cursor() as cur:

            # INSERT: 20 new CRM accounts
            for _ in range(20):

                account_id = f"CRM-{uuid4().hex[:12]}"

                cur.execute("""
                    INSERT INTO crm.accounts (
                        account_id,
                        account_name,
                        tax_id,
                        industry,
                        customer_segment,
                        email,
                        city,
                        country,
                        status
                    )
                    VALUES (
                        %s, %s, %s, %s, %s,
                        %s, %s, 'MA', 'ACTIVE'
                    )
                """, (
                    account_id,
                    fake.company(),
                    f"TAX-{uuid4().hex[:12]}",
                    "Manufacturing",
                    "ENTERPRISE",
                    fake.company_email(),
                    "Casablanca",
                ))

            print("INSERT: 20 CRM accounts")

            # UPDATE: 10 existing CRM accounts
            cur.execute("""
                UPDATE crm.accounts
                SET city = CASE
                    WHEN city = 'Rabat' THEN 'Casablanca'
                    ELSE 'Rabat'
                END
                WHERE account_id IN (
                    SELECT account_id
                    FROM crm.accounts
                    WHERE account_id ~ '^CRM-[0-9]{7}$'
                    ORDER BY account_id
                    LIMIT 10
                )
            """)

            print(f"UPDATE: {cur.rowcount} CRM accounts")

            # UPDATE: 5 existing product prices
            cur.execute("""
                UPDATE erp.products
                SET list_price = ROUND(list_price * 1.10, 2)
                WHERE product_id IN (
                    SELECT product_id
                    FROM erp.products
                    ORDER BY product_id
                    LIMIT 5
                )
            """)

            print(f"UPDATE: {cur.rowcount} ERP products")

    print("Simulation committed successfully")


if __name__ == "__main__":
    simulate_changes()
