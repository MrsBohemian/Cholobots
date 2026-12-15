# ABOUTME: Pins the customer cards page's temperature buttons to the state they save (bug #200).
# ABOUTME: Reads mobile/customers.html as text; runs no JavaScript and touches no database.

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CUSTOMERS_HTML = ROOT / "mobile" / "customers.html"


def _button_onclick(label):
    """The onclick of the temperature button whose text starts with `label`."""
    html = CUSTOMERS_HTML.read_text(encoding="utf-8")
    match = re.search(r'<button[^>]*onclick="([^"]+)"[^>]*>\s*' + re.escape(label), html)
    assert match, f"no button labelled {label!r} in {CUSTOMERS_HTML.name}"
    return match.group(1)


def test_do_not_pursue_button_saves_do_not_pursue():
    # saveCustomerTemperature writes do_not_pursue = true only when its third
    # argument is true; -10 alone leaves the customer pursuable.
    assert _button_onclick("Do not pursue") == "setTemperature(-10, true)"


def test_archive_button_keeps_customer_pursuable():
    assert _button_onclick("Archive") == "setTemperature(0, false)"
