# ABOUTME: Pins the digit-join normaliser the text tool applies to the PDF text layer.
# ABOUTME: Pure functions over Word values; imports nothing from the bot.
import pytest

from tools.manualparse.document import Word
from tools.manualparse.normalise import join_kerned_digits, words_to_text


def w(text, x0, x1, top=100.0, bottom=110.0):
    return Word(text=text, x0=x0, x1=x1, top=top, bottom=bottom)


def texts(words):
    return [word.text for word in words]


def test_kerned_code_merges():
    merged = join_kerned_digits([w("65", 10, 21), w("103", 23, 40)])
    assert texts(merged) == ["65103"]
    assert (merged[0].x0, merged[0].x1) == (10, 40)


def test_wide_gap_stays_split():
    assert texts(join_kerned_digits([w("2", 10, 15), w("4", 55, 60)])) == ["2", "4"]


def test_different_lines_never_merge():
    words = [w("65", 10, 21, top=100, bottom=110), w("103", 22, 40, top=120, bottom=130)]
    assert texts(join_kerned_digits(words)) == ["65", "103"]


@pytest.mark.parametrize("left, right", [("A", "103"), ("65", "x1"), ("65", "103,"), ("65-", "103")])
def test_non_digit_neighbours_never_merge(left, right):
    assert texts(join_kerned_digits([w(left, 10, 21), w(right, 22, 40)])) == [left, right]


def test_three_piece_split_merges_when_all_gaps_small():
    words = [w("6", 10, 15), w("51", 16, 27), w("03", 28, 39)]
    assert texts(join_kerned_digits(words)) == ["65103"]


def test_empty_input():
    assert join_kerned_digits([]) == []
    assert words_to_text([]) == ""


def test_words_to_text_orders_lines_top_to_bottom_and_words_left_to_right():
    words = [
        w("world", 40, 70, top=100, bottom=110),
        w("second", 10, 50, top=130, bottom=140),
        w("hello", 10, 35, top=100.4, bottom=110.4),
    ]
    assert words_to_text(words) == "hello world\nsecond"


@pytest.mark.parametrize("left, right, expected", [("661", "83L", "66183L"), ("661", "83R", "66183R")])
def test_left_right_suffix_on_the_last_digit_group_still_merges(left, right, expected):
    assert texts(join_kerned_digits([w(left, 10, 30), w(right, 30, 50)])) == [expected]


@pytest.mark.parametrize("left, right", [("83L", "12"), ("65", "103LRX"), ("65", "L")])
def test_suffix_rule_stays_narrow(left, right):
    assert texts(join_kerned_digits([w(left, 10, 21), w(right, 22, 40)])) == [left, right]
