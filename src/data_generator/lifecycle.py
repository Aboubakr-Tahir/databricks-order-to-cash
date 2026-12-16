"""Reproducible Order-to-Cash scenario. Each step commits independently."""

import argparse
from datetime import date, timedelta

from .database import get_connection


def context(conn, actor, reason, operation):
    conn.execute(
        "SELECT set_config('otc.actor',%s,true), set_config('otc.reason',%s,true), "
        "set_config('otc.operation_id',%s,true)", (actor, reason, operation)
    )


def simulate(conn, case, day=date(2026, 1, 5)):
    if not case or len(case) > 30 or not case.isalnum():
        raise ValueError("Use a unique alphanumeric case ID of 1 to 30 characters")
    if conn.info.transaction_status:
        raise ValueError("Start the simulation outside a transaction")
    key = "CDC-" + case
    args = dict(k=key, day=day, due=day + timedelta(days=30))
    with conn.transaction():
        conn.execute("""INSERT INTO crm.accounts(account_id, account_name, tax_id, city)
            VALUES (%(k)s,%(k)s,%(k)s,'Rabat')""", args)
        conn.execute("""INSERT INTO crm.opportunities(opportunity_id,account_id,opportunity_name,
            estimated_amount,stage,probability) VALUES (%(k)s,%(k)s,%(k)s,10000,'PROPOSAL',70)""", args)
    with conn.transaction():
        conn.execute("""UPDATE crm.opportunities SET stage='CLOSED_WON', probability=100,
            actual_close_date=%(day)s WHERE opportunity_id=%(k)s""", args)
        conn.execute("""INSERT INTO erp.customers(customer_id,crm_account_id,customer_name,tax_id,city)
            VALUES (%(k)s,%(k)s,%(k)s,%(k)s,'Rabat')""", args)
        conn.execute("""INSERT INTO erp.products(product_id,sku,product_name,unit_cost,list_price)
            VALUES (%(k)s,%(k)s,%(k)s,6000,10000)""", args)
        conn.execute("""INSERT INTO erp.sales_orders(order_id,customer_id,crm_opportunity_id,
            order_date,total_amount,status) VALUES (%(k)s,%(k)s,%(k)s,%(day)s,10000,'CONFIRMED')""", args)
        conn.execute("""INSERT INTO erp.sales_order_lines(order_line_id,order_id,product_id,quantity,
            unit_price,unit_cost,line_amount) VALUES (%(k)s,%(k)s,%(k)s,1,10000,6000,10000)""", args)
    with conn.transaction():
        context(conn, "billing", "Issued after delivery", key + "-issue")
        conn.execute("""INSERT INTO erp.deliveries(delivery_id,order_id,warehouse_code,scheduled_date,
            shipped_at,delivered_at,status) VALUES (%(k)s,%(k)s,'RBA',%(day)s,%(day)s,%(day)s,'DELIVERED')""", args)
        conn.execute("""INSERT INTO erp.delivery_lines(delivery_line_id,delivery_id,order_line_id,
            quantity_shipped,quantity_delivered) VALUES (%(k)s,%(k)s,%(k)s,1,1)""", args)
        conn.execute("UPDATE erp.sales_orders SET status='DELIVERED' WHERE order_id=%(k)s", args)
        conn.execute("""INSERT INTO sap.customers(customer_id,erp_customer_id,legal_name,tax_id,city)
            VALUES (%(k)s,%(k)s,%(k)s,%(k)s,'Rabat')""", args)
        conn.execute("""INSERT INTO sap.invoices(invoice_id,customer_id,erp_order_id,invoice_date,
            due_date,total_amount,status) VALUES (%(k)s,%(k)s,%(k)s,%(day)s,%(due)s,10000,'OPEN')""", args)
        conn.execute("""INSERT INTO sap.invoice_lines(invoice_line_id,invoice_id,erp_order_line_id,
            erp_delivery_line_id,quantity,unit_price,line_amount)
            VALUES (%(k)s,%(k)s,%(k)s,%(k)s,1,10000,10000)""", args)

    balances = []
    for n, amount, status in [(0, 0, "OPEN"), (1, 4000, "PARTIALLY_PAID"), (2, 6000, "PAID")]:
        with conn.transaction():
            if amount:
                payment = f"{key}-p{n}"
                context(conn, "cashier", "Confirmed bank transfer", payment)
                conn.execute("""INSERT INTO sap.payments(payment_id,customer_id,payment_date,
                    amount,payment_method,status) VALUES (%s,%s,%s,%s,'BANK_TRANSFER','CONFIRMED')""",
                    (payment, key, day + timedelta(days=n), amount))
                conn.execute("""INSERT INTO sap.payment_allocations(allocation_id,payment_id,
                    invoice_id,allocated_amount,allocation_date) VALUES (%s,%s,%s,%s,%s)""",
                    (payment, payment, key, amount, day + timedelta(days=n)))
                conn.execute("UPDATE sap.invoices SET status=%s WHERE invoice_id=%s", (status, key))
            balances.append(conn.execute("""SELECT total_amount - COALESCE(
                (SELECT sum(allocated_amount) FROM sap.payment_allocations WHERE invoice_id=%s),0)
                FROM sap.invoices WHERE invoice_id=%s""", (key,key)).fetchone()[0])
    return balances


def exceptions(conn, case, day=date(2026, 1, 5)):
    """Exercise duplicate-key updates, rollback and removal of an unallocated payment."""
    key = "CDC-" + case
    payment = key + "-failed"
    with conn.transaction():
        context(conn, "cashier", "Declined transfer", payment)
        conn.execute("""INSERT INTO sap.payments(payment_id,customer_id,payment_date,
            amount,payment_method,status) VALUES (%s,%s,%s,100,'BANK_TRANSFER','FAILED')""",
            (payment, key, day))
    with conn.transaction():
        context(conn, "supervisor", "Correct reference and cancel failed transfer", payment+"-fix")
        conn.execute("UPDATE sap.payments SET payment_reference='corrected' WHERE payment_id=%s", (payment,))
        conn.execute("UPDATE sap.payments SET status='CANCELLED' WHERE payment_id=%s", (payment,))
    with conn.transaction(force_rollback=True):
        context(conn, "supervisor", "Rollback test", payment+"-rollback")
        conn.execute("UPDATE sap.payments SET amount=999 WHERE payment_id=%s", (payment,))
    with conn.transaction():
        context(conn, "supervisor", "Remove cancelled test payment", payment+"-delete")
        conn.execute("DELETE FROM sap.payments WHERE payment_id=%s AND status='CANCELLED'", (payment,))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("case")
    parser.add_argument("--exceptions", action="store_true")
    parser.add_argument("--date", type=date.fromisoformat, default=date(2026, 1, 5))
    args = parser.parse_args()
    with get_connection() as connection:
        print(simulate(connection, args.case, args.date))
        if args.exceptions:
            exceptions(connection, args.case, args.date)
