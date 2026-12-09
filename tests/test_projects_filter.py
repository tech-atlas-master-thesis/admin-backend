import asyncio
import json
import math
import random
import re
import time
from collections import Counter

import pandas as pd
import pytest

from pipelineFramework import EventType
from pipeline_configs.transform_steps.project_extract import ProjectExtractStep, MATCH_ONLY_COLUMNS
from pipeline_configs.transform_steps.project_normalize import ProjectNormalizeStep
from pipeline_configs.transform_steps.projects_filter import FIELD_SOURCES, ProjectsFilterStep
from pipeline_configs.transform_steps.technology_matcher import (
    ScoreWeights,
    Source,
    project_texts,
    score_project,
    technologies_from_config,
)

TECH_CONFIG = [
    {
        "label": "KI",
        "technologies": [
            {
                "label": "Maschinelles Lernen",
                "short": "ml",
                "searchTerms": {
                    "anyOf": ["Machine Learning", "supervised learning", "self-supervised learning", "LLM"],
                    "excluded": [],
                },
            },
        ],
    },
    {
        "label": "Energie",
        "technologies": [
            {
                "label": "Wasserstoff",
                "short": "h2",
                "searchTerms": {"anyOf": ["Wasserstoff"], "excluded": ["Wasserstoffperoxid", "Peroxid"]},
            },
            {"label": "SAF", "short": "saf", "searchTerms": {"anyOf": ["SAF"], "excluded": []}},
        ],
    },
    {
        "label": "Material",
        "technologies": [
            {
                "label": "Nanomaterialien",
                "short": "nano",
                "searchTerms": {"anyOf": ["Graphen", "Photonik", "großes Sprachmodell"], "excluded": []},
            },
            {
                "label": "Industrie 4.0",
                "short": "i40",
                "searchTerms": {"anyOf": ["Industrie 4.0", "E/E-Architektur"], "excluded": []},
            },
        ],
    },
]
TECHS = technologies_from_config(TECH_CONFIG)
FIELDS = {"title": ["title"], "keywords": [Source("keywords", split=True)], "abstract": ["abstract"]}


def score(project, weights=ScoreWeights(), fields=FIELDS):
    return score_project(project_texts(project, fields), TECHS, weights)


def evidence(weight, hits):
    return weight * (1 + math.log(hits))


async def result_of(step, results, user_config=None):
    async for event, event_type in step.run(user_config=user_config or {}, results=results, events=[]):
        if event_type == EventType.RESULT:
            return event
    return None


def test_field_weights_add_up_and_repeats_saturate():
    match = score(
        {
            "title": "Machine learning for sensors",
            "keywords": "Machine Learning, Robotik",
            "abstract": "We apply machine learning. Machine Learning again.",
        }
    )
    entry = match["ml"]
    assert entry["matches"]["title"] == {"Machine Learning": 1}
    assert entry["matches"]["abstract"] == {"Machine Learning": 2}
    assert entry["counted"] == {"title": 1, "keywords": 1, "disciplines": 0, "abstract": 2}
    assert entry["score"] == pytest.approx(5 + 5 + evidence(2, 2), abs=1e-4)


def test_a_title_or_keyword_hit_alone_passes_the_default_threshold():
    weights, threshold = ScoreWeights(), ProjectsFilterStep.DEFAULTS["SCORE_THRESHOLD"]
    assert score({"title": "Wasserstoff"}, weights)["h2"]["score"] >= threshold
    assert score({"keywords": "Wasserstoff, Energie"}, weights)["h2"]["score"] >= threshold
    assert score({"abstract": "Wasserstoff"}, weights)["h2"]["score"] < threshold


def test_whole_words_only():
    match = score({"title": "Safety of LLMs", "abstract": "Wasserstofftankstelle und LLM-basierte Agenten"})
    assert "saf" not in match
    assert "h2" not in match
    assert match["ml"]["matches"]["title"] == {"LLM": 1}
    assert match["ml"]["matches"]["abstract"] == {"LLM": 1}


def test_inflection_adds_endings_but_never_shortens_a_term():
    assert score({"abstract": "Graphene und Graphens"})["nano"]["matches"]["abstract"] == {"Graphen": 2}
    assert "nano" not in score({"abstract": "Graph neural networks on graphs"})
    assert "nano" not in score({"abstract": "Photonen und Photon"})
    assert score({"abstract": "Wasserstoffs"})["h2"]["matches"]["abstract"] == {"Wasserstoff": 1}
    assert score({"abstract": "GROSSES SPRACHMODELL"})["nano"]["matches"]["abstract"] == {"großes Sprachmodell": 1}


def test_acronyms_are_case_sensitive_and_only_take_a_plural_s():
    assert score({"abstract": "LLMs and LLM"})["ml"]["matches"]["abstract"] == {"LLM": 2}
    assert "ml" not in score({"abstract": "llm"})
    assert "saf" not in score({"abstract": "Safe, SAFE, SAFen"})


def test_forms_record_how_a_term_was_written():
    entry = score({"abstract": "Graphene and machine-learning"})
    assert entry["nano"]["forms"] == {"Graphen": ["Graphene"]}
    assert entry["ml"]["forms"] == {"Machine Learning": ["machine-learning"]}
    assert "forms" not in score({"abstract": "Wasserstoff"})["h2"]


def test_overlapping_terms_count_once():
    match = score({"abstract": "self-supervised learning and unsupervised learning"})
    assert match["ml"]["matches"]["abstract"] == {"self-supervised learning": 1}


def test_phrases_match_across_line_breaks_and_hyphens_but_not_punctuation_or_keywords():
    assert score({"abstract": "machine\nlearning"})["ml"]["counted"]["abstract"] == 1
    assert score({"abstract": "machine-learning"})["ml"]["counted"]["abstract"] == 1
    assert score({"abstract": "a machine. Learning b"}) == {}
    assert score({"keywords": ["Machine", "Learning"]}) == {}
    assert score({"keywords": "['Machine', 'Learning']"}) == {}
    assert score({"keywords": "Machine, Learning"}) == {}
    assert score({"keywords": "Machine;Learning"}) == {}


def test_terms_with_their_own_separators():
    match = score({"abstract": "Industrie 4.0 und E/E-Architektur, aber nicht Industrie 4,0"})
    assert match["i40"]["matches"]["abstract"] == {"Industrie 4.0": 1, "E/E-Architektur": 1}


def test_a_field_counts_its_best_text_not_the_sum():
    fields = {
        "title": [Source("title"), Source("short"), Source("title_en")],
        "abstract": [Source("abstract_parts", parts=True, fallback="abstract"), Source("abstract_en")],
    }
    project = {
        "title": "Machine Learning für Wasserstoff",
        "short": "Machine Learning",
        "title_en": "Machine learning for hydrogen",
        "abstract_parts": ["Machine Learning, Machine Learning", "Machine Learning"],
        "abstract_en": "Machine learning",
    }
    entry = score(project, fields=fields)["ml"]
    assert entry["matches"]["title"] == {"Machine Learning": 3}
    assert entry["counted"]["title"] == 1
    assert entry["matches"]["abstract"] == {"Machine Learning": 4}
    assert entry["counted"]["abstract"] == 2
    assert entry["score"] == pytest.approx(5 + evidence(2, 2), abs=1e-4)


def test_abstract_falls_back_when_there_are_no_parts():
    project = {"abstract_parts": None, "abstract": "Wasserstoff"}
    assert score(project, fields=FIELD_SOURCES)["h2"]["counted"]["abstract"] == 1
    project = {"abstract_parts": "[]", "abstract": "Wasserstoff"}
    assert score(project, fields=FIELD_SOURCES)["h2"]["counted"]["abstract"] == 1


def test_disciplines_have_their_own_weight():
    project = {"disciplines": "Informatik, Wasserstoff", "keywords": "Energie"}
    entry = score(project, fields=FIELD_SOURCES)["h2"]
    assert entry["matches"]["disciplines"] == {"Wasserstoff": 1}
    assert entry["matches"]["keywords"] == {}
    assert entry["score"] == 2


def test_excluded_terms_subtract_with_multiplier():
    project = {"title": "Peroxid", "abstract": "Wasserstoff und Wasserstoffperoxid"}
    assert score(project)["h2"]["score"] == 2 - (5 + 2)
    assert score(project, ScoreWeights(excluded_multiplier=2))["h2"]["score"] == 2 - 2 * (5 + 2)


def test_shorts_must_be_unique():
    config = [{"label": "F", "technologies": [TECH_CONFIG[1]["technologies"][0], TECH_CONFIG[1]["technologies"][0]]}]
    with pytest.raises(ValueError, match="h2"):
        technologies_from_config(config)


def test_projects_without_hits_have_no_entries():
    assert score({"title": "Nothing here", "abstract": None, "keywords": float("nan")}) == {}


def scraper_frame():
    base = {
        "start": "2024-01-15",
        "end": "2025-01-15",
        "status": "laufend",
        "keywords": "a, b",
        "keyTechnologies": json.dumps(["SAF"]),
        "organisations": json.dumps([{"organisationName": "TU Wien", "role_in_project": "LEADER"}]),
        "data_source": "FFG",
        "bidding": "Call 1",
        "programme": "Programme 1",
    }
    return pd.DataFrame(
        [
            {**base, "externalId": "1", "title": "Machine Learning project", "abstract": "Wasserstoff"},
            {**base, "externalId": "2", "title": "Other", "abstract": "Machine Learning"},
            {**base, "externalId": "3", "title": "Other", "title_en": "Machine Learning", "abstract": "x"},
        ]
    )


@pytest.mark.asyncio
async def test_filter_keeps_only_technologies_above_threshold():
    extracted = await result_of(ProjectExtractStep(), {"getScraperResults": scraper_frame()})
    filtered = await result_of(
        ProjectsFilterStep(), {"project_extract": extracted, "getTechnologyConfiguration": TECH_CONFIG}
    )

    assert [p["externalId"] for p in filtered] == ["1", "3"]
    assert json.loads(filtered[0]["keyTechnologies"]) == ["Maschinelles Lernen"]
    no_hits = {"title": 0, "keywords": 0, "disciplines": 0, "abstract": 0}
    assert filtered[0]["_match"]["h2"] == {
        "label": "Wasserstoff",
        "score": 2.0,
        "matches": {"title": {}, "keywords": {}, "disciplines": {}, "abstract": {"Wasserstoff": 1}},
        "counted": {**no_hits, "abstract": 1},
        "excluded": {"title": {}, "keywords": {}, "disciplines": {}, "abstract": {}},
        "countedExcluded": no_hits,
        "passed": False,
    }
    assert filtered[0]["_match"]["ml"]["passed"] is True
    # The English title counts as title.
    assert filtered[1]["_match"]["ml"]["score"] == 5


@pytest.mark.asyncio
async def test_threshold_is_configurable():
    extracted = await result_of(ProjectExtractStep(), {"getScraperResults": scraper_frame()})
    filtered = await result_of(
        ProjectsFilterStep(),
        {"project_extract": extracted, "getTechnologyConfiguration": TECH_CONFIG},
        {"SCORE_THRESHOLD": 1},
    )
    assert [p["externalId"] for p in filtered] == ["1", "2", "3"]
    assert json.loads(filtered[0]["keyTechnologies"]) == ["Maschinelles Lernen", "Wasserstoff"]


@pytest.mark.asyncio
async def test_normalize_output_only_gains_the_match_field():
    frame = scraper_frame()
    extracted = await result_of(ProjectExtractStep(), {"getScraperResults": frame})
    status = {"STATUS_MAPPING": {"laufend": "ONGOING"}}

    # What normalize produced before projects_filter existed: extract output without the new columns, with the
    # keyTechnologies the scraper used to deliver (extract no longer passes it on, projects_filter sets it).
    legacy = [
        {
            **{k: v for k, v in p.items() if k not in ("grant", *MATCH_ONLY_COLUMNS)},
            "keyTechnologies": None,
        }
        for p in extracted
    ]
    before = await result_of(ProjectNormalizeStep(), {"projects_filter": legacy}, status)

    filtered = await result_of(
        ProjectsFilterStep(), {"project_extract": extracted, "getTechnologyConfiguration": TECH_CONFIG}
    )
    after = await result_of(ProjectNormalizeStep(), {"projects_filter": filtered}, status)

    before_by_id = {p["externalId"]: p for p in before}
    for project in after:
        old = before_by_id[project["externalId"]]
        assert set(project) == set(old) | {"_match"}
        assert {k: v for k, v in project.items() if k not in ("_match", "keyTechnologies")} == {
            k: v for k, v in old.items() if k != "keyTechnologies"
        }
        assert isinstance(project["keyTechnologies"], str)


ENDINGS = ("", "s", "e", "n", "en", "es", "er", "ern", "ns", "ens")


def reference_pattern(term):
    # The straightforward version the token index must agree with: one regex per term, scanned over the whole text.
    words = re.findall(r"\w+", term)
    separators = [
        term[a.end() : b.start()].strip()
        for a, b in zip(re.finditer(r"\w+", term), list(re.finditer(r"\w+", term))[1:])
    ]
    parts = []
    for i, word in enumerate(words):
        acronym = len(word) <= 5 and (word.isupper() or sum(c.isupper() for c in word) >= 2)
        if acronym:
            parts.append(f"(?-i:{re.escape(word)}s?)")
        else:
            parts.append(f"(?:{'|'.join(re.escape(word.casefold() + e) for e in ENDINGS)})")
        if i < len(separators):
            gap = r"[\s\-\u2010-\u2015]+"
            if separators[i]:
                gap = rf"(?:{gap}|\s*{re.escape(separators[i])}\s*)"
            parts.append(gap)
    return "".join(parts)


def reference_count(terms, text):
    terms = sorted(set(terms), key=lambda t: len(re.findall(r"\w+", t)), reverse=True)
    pattern = re.compile(r"(?<!\w)(?:" + "|".join(map(reference_pattern, terms)) + r")(?!\w)", re.IGNORECASE)
    return sum(1 for _ in pattern.finditer(text))


def test_token_index_finds_the_same_matches_as_a_full_scan():
    rng = random.Random(5)
    words = ["self", "supervised", "learning", "learnings", "machine", "LLM", "LLMs", "llm", "Wasserstoff"]
    words += ["Wasserstoffs", "peroxid", "saf", "SAF", "SAFE", "x", "self-supervised learning", "supervised  learning"]
    words += ["Wasserstoffperoxid", "Graphen", "Graphene", "Graph", "Industrie", "4", "0", "4.0", "E", "E/E"]
    separators = [" ", "  ", "\n", "-", ", ", "_", "", ".", "/"]
    matched = 0
    for tech in TECHS:
        for _ in range(300):
            text = "".join(rng.choice(words) + rng.choice(separators) for _ in range(rng.randint(1, 12)))
            entry = score_project({"abstract": [text]}, TECHS, ScoreWeights()).get(tech.short)
            found = sum(entry["matches"]["abstract"].values()) if entry else 0
            found_excluded = sum(entry["excluded"]["abstract"].values()) if entry else 0
            assert found == reference_count(tech.any_of, text), text
            if tech.excluded:
                assert found_excluded == reference_count(tech.excluded, text), text
            matched += found
    assert matched > 100


@pytest.mark.asyncio
async def test_filter_does_not_stall_the_event_loop():
    abstract = " ".join(["Wir untersuchen Machine Learning und Wasserstoff in der Praxis."] * 40)
    projects = [
        {"externalId": str(i), "title": "Projekt", "abstract": abstract, "data_source": "FFG"} for i in range(3000)
    ]
    step = asyncio.create_task(
        result_of(ProjectsFilterStep(), {"project_extract": projects, "getTechnologyConfiguration": TECH_CONFIG})
    )
    longest = 0.0
    while not step.done():
        started = time.perf_counter()
        await asyncio.sleep(0.005)
        longest = max(longest, time.perf_counter() - started)

    assert len(step.result()) == 3000
    assert longest < 0.25
