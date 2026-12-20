"""Phone numbers written the North American way are private data too."""
from app import privatedata as pd


def test_north_american_numbers():
    phone = pd.VALUES["phone"]
    for v in ("(314) 555-0100", "314-555-0100", "314.555.0100", "+1 314 555 0100", "1-314-555-0100", "(206)555-0101"):
        assert phone(v), v
    for v in ("3145550100", "123-45-6789", "12345-6789", "2026-11-28", "314-5550-100"):
        assert not phone(v), v
    assert phone("+31 6 12345678") and phone("0612345678")            # the formats that worked before still do


def test_fax_columns_count_as_phone_by_name():
    import re
    assert re.search(pd.NAMES["phone"], "faxnumber") and re.search(pd.NAMES["phone"], "fax")
