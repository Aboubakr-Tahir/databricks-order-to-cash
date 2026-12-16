"""Exercise a fresh test database only, using the simulator role."""
import os

import pytest


@pytest.mark.skipif(os.getenv("POSTGRES_DB") != "otc_test", reason="disposable database only")
def test_settlement():
    from src.data_generator.database import get_connection
    from src.data_generator.lifecycle import simulate, exceptions
    from uuid import uuid4
    with get_connection() as conn:
        case = uuid4().hex[:10]
        assert simulate(conn, case) == [10000, 6000, 0]
        exceptions(conn, case)
        assert conn.execute("SELECT count(*) FROM sap.payments WHERE payment_id=%s",
                            ("CDC-" + case + "-failed",)).fetchone()[0] == 0
