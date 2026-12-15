# ABOUTME: Unit tests for Obi Juan's WTP pricing helpers behind !oestimate: keyword scoring and the summary text.
# ABOUTME: NULL keyword, category, priority or price columns used to raise and leave !oestimate silent (bug #242).


def test_scores_sum_matching_priorities(obijuan):
    rows = [
        {"category": "deck", "keyword": "deck", "priority": 2},
        {"category": "deck", "keyword": "rebuild", "priority": 1},
        {"category": "fence", "keyword": "fence", "priority": 5},
    ]
    assert obijuan.score_wtp_categories(rows, "Rebuild the DECK") == {"category": "deck", "score": 3}


def test_scores_null_priority_counts_as_one(obijuan):
    rows = [{"category": "deck", "keyword": "deck", "priority": None}]
    assert obijuan.score_wtp_categories(rows, "rebuild the deck") == {"category": "deck", "score": 1}


def test_scores_skip_null_keyword_or_category(obijuan):
    rows = [
        {"category": "deck", "keyword": None, "priority": 9},
        {"category": None, "keyword": "deck", "priority": 9},
        {"category": "deck", "keyword": "deck", "priority": 2},
    ]
    assert obijuan.score_wtp_categories(rows, "rebuild the deck") == {"category": "deck", "score": 2}


def test_scores_no_match_is_none(obijuan):
    rows = [{"category": "deck", "keyword": "deck", "priority": 1}]
    assert obijuan.score_wtp_categories(rows, "paint the fence") is None


def test_summary_formats_prices(obijuan):
    pricing = {
        "category": "deck",
        "sample_size": 4,
        "median_amount": 1500,
        "recommended_starting_price": 1650.5,
        "recommended_premium_anchor": 2000,
    }
    summary = obijuan.format_wtp_summary(pricing, 3)
    assert "Sample Size: 4 jobs" in summary
    assert "Median Price: $1500.00" in summary
    assert "Recommended Starting Quote: $1650.50" in summary
    assert "Premium Range: $2000.00" in summary


def test_summary_null_prices_print_na(obijuan):
    pricing = {
        "category": "deck",
        "sample_size": None,
        "median_amount": None,
        "recommended_starting_price": None,
        "recommended_premium_anchor": None,
    }
    summary = obijuan.format_wtp_summary(pricing, 1)
    assert "Sample Size: n/a" in summary
    assert "Median Price: n/a" in summary
    assert "Recommended Starting Quote: n/a" in summary
    assert "Premium Range: n/a" in summary
