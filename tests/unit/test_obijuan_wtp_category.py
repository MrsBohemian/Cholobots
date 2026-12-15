# ABOUTME: Unit tests for Obi Juan's WTP keyword scoring (bug #54).
# ABOUTME: Keywords match whole words only; a missing priority counts as 1 and a missing keyword is skipped.


def _rule(category, keyword, priority=1):
    return {"category": category, "keyword": keyword, "priority": priority}


def test_score_wtp_categories_ignores_keyword_inside_another_word(obijuan):
    rules = [_rule("painting", "art")]

    assert obijuan.score_wtp_categories(rules, "start the deck repair") is None


def test_score_wtp_categories_matches_whole_word_case_insensitively(obijuan):
    rules = [_rule("painting", "art"), _rule("decks", "deck", 3)]

    assert obijuan.score_wtp_categories(rules, "Deck and wall ART") == {"category": "decks", "score": 3}


def test_score_wtp_categories_matches_multi_word_keyword(obijuan):
    rules = [_rule("assembly", "pergola kit", 2)]

    assert obijuan.score_wtp_categories(rules, "install a pergola kit out back") == {
        "category": "assembly",
        "score": 2,
    }


def test_score_wtp_categories_counts_null_priority_as_one(obijuan):
    rules = [_rule("decks", "deck", None), _rule("decks", "joist", None)]

    assert obijuan.score_wtp_categories(rules, "deck joist rot") == {"category": "decks", "score": 2}


def test_score_wtp_categories_skips_rules_without_keyword(obijuan):
    rules = [_rule("decks", None), _rule("decks", ""), _rule("fences", "gate")]

    assert obijuan.score_wtp_categories(rules, "gate latch") == {"category": "fences", "score": 1}
