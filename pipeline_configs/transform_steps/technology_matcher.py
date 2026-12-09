import ast
import math
import re
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Tuple, Union

FIELDS = ("title", "keywords", "disciplines", "abstract")

# A text word matches a configured word when it is the configured word plus one of these endings. The configured
# word is never shortened, so "Graphen" matches "Graphene" but not "Graph", and "Photonik" never matches "Photon".
ENDINGS = ("", "s", "e", "n", "en", "es", "er", "ern", "ns", "ens")
# Acronyms match case-sensitively and only take a plural "s": "LLM" matches "LLMs", "SAF" does not match "Safe".
ACRONYM_ENDINGS = ("", "s")

_WORD = re.compile(r"\w+")
# The words of a phrase may be separated in the text by whitespace and hyphens, or by the separator the
# configured term itself uses ("Industrie 4.0", "E/E-Architektur"). Anything else ends the phrase.
_PHRASE_GAP = re.compile(r"[\s\-‐-―]+")
# Joins list entries (keywords, parts of a list column). "|" is no phrase gap, so no phrase runs across entries.
_ENTRY_SEPARATOR = " | "
# Keyword strings come as "a, b, c" (combined scraper result) or "a; b; c" (FFG).
_KEYWORD_SPLIT = re.compile(r"\s*[;,|]\s*")


def _is_acronym(word: str) -> bool:
    if len(word) > 5 or not any(c.isupper() for c in word):
        return False
    return word.isupper() or sum(c.isupper() for c in word) >= 2


@dataclass(frozen=True)
class _TermWord:
    forms: frozenset
    literal: bool

    def accepts(self, original: str, folded: str) -> bool:
        return (original if self.literal else folded) in self.forms


def _term_word(word: str) -> _TermWord:
    if _is_acronym(word):
        return _TermWord(frozenset(word + ending for ending in ACRONYM_ENDINGS), True)
    folded = word.casefold()
    return _TermWord(frozenset(folded + ending for ending in ENDINGS), False)


@dataclass(frozen=True)
class _Term:
    text: str
    words: Tuple[_TermWord, ...]
    separators: Tuple[str, ...]

    @classmethod
    def parse(cls, text: str) -> Optional["_Term"]:
        found = list(_WORD.finditer(text))
        if not found:
            return None
        separators = tuple(text[a.end() : b.start()].strip() for a, b in zip(found, found[1:]))
        return cls(text, tuple(_term_word(word.group(0)) for word in found), separators)


@dataclass
class TechnologyTerms:
    label: str
    short: str
    any_of: List[str]
    excluded: List[str]
    positive: List[_Term] = field(init=False, repr=False)
    negative: List[_Term] = field(init=False, repr=False)

    def __post_init__(self):
        self.positive = [term for term in map(_Term.parse, dict.fromkeys(self.any_of)) if term]
        self.negative = [term for term in map(_Term.parse, dict.fromkeys(self.excluded)) if term]

    @classmethod
    def from_config(cls, config: Dict[str, Any]) -> "TechnologyTerms":
        search = config.get("searchTerms") or {}
        if "anyOf" not in search:
            raise KeyError(f"Technology configuration {config.get('label')} has no searchTerms.anyOf")
        if not config.get("short"):
            raise KeyError(f"Technology configuration {config.get('label')} has no short")
        return cls(config.get("label"), config["short"], search["anyOf"], search.get("excluded") or [])


class _Token:
    __slots__ = ("original", "folded", "start", "end")

    def __init__(self, found: re.Match):
        self.original = found.group(0)
        self.folded = self.original.casefold()
        self.start = found.start()
        self.end = found.end()


# (technology index, excluded?) -> {term as configured: count}
TextHits = Dict[Tuple[int, bool], Dict[str, int]]


# The configured technologies plus a lookup from every form of the first word of a term to the terms it starts.
class TechnologyIndex(List[TechnologyTerms]):
    def __init__(self, technologies: Iterable[TechnologyTerms]):
        super().__init__(technologies)
        self._folded: Dict[str, List[Tuple[int, bool, _Term]]] = {}
        self._literal: Dict[str, List[Tuple[int, bool, _Term]]] = {}
        for index, tech in enumerate(self):
            for excluded, terms in ((False, tech.positive), (True, tech.negative)):
                for term in terms:
                    first = term.words[0]
                    target = self._literal if first.literal else self._folded
                    for form in first.forms:
                        target.setdefault(form, []).append((index, excluded, term))

    def find(self, text: str) -> Tuple[TextHits, Dict[Tuple[int, str], set]]:
        tokens = [_Token(found) for found in _WORD.finditer(text)]
        hits: TextHits = {}
        forms: Dict[Tuple[int, str], set] = {}
        free_from: Dict[Tuple[int, bool], int] = {}
        for position, token in enumerate(tokens):
            candidates = [*self._folded.get(token.folded, ()), *self._literal.get(token.original, ())]
            if not candidates:
                continue
            # Per technology and polarity, the longest term starting here wins.
            best: Dict[Tuple[int, bool], Tuple[int, _Term]] = {}
            for index, excluded, term in candidates:
                key = (index, excluded)
                if position < free_from.get(key, 0):
                    continue
                length = self._match_length(text, tokens, position, term)
                if length and (key not in best or length > best[key][0]):
                    best[key] = (length, term)
            for key, (length, term) in best.items():
                counts = hits.setdefault(key, {})
                counts[term.text] = counts.get(term.text, 0) + 1
                free_from[key] = position + length
                forms.setdefault((key[0], term.text), set()).add(text[token.start : tokens[position + length - 1].end])
        return hits, forms

    @staticmethod
    def _match_length(text: str, tokens: List[_Token], position: int, term: _Term) -> int:
        if position + len(term.words) > len(tokens):
            return 0
        for offset, word in enumerate(term.words):
            token = tokens[position + offset]
            if not word.accepts(token.original, token.folded):
                return 0
            if offset:
                gap = text[tokens[position + offset - 1].end : token.start]
                separator = term.separators[offset - 1]
                if not (_PHRASE_GAP.fullmatch(gap) or (separator and gap.strip() == separator)):
                    return 0
        return len(term.words)


@dataclass
class ScoreWeights:
    title: float = 5
    keywords: float = 5
    disciplines: float = 2
    abstract: float = 2
    excluded_multiplier: float = 1

    def of(self, field_name: str) -> float:
        return getattr(self, field_name)


def technologies_from_config(tech_config: List[Dict[str, Any]]) -> TechnologyIndex:
    technologies = [
        TechnologyTerms.from_config(tech) for tech_field in tech_config for tech in tech_field["technologies"]
    ]
    shorts = [tech.short for tech in technologies]
    duplicates = sorted({short for short in shorts if shorts.count(short) > 1})
    if duplicates:
        raise ValueError(f"Technology shorts must be unique, duplicated: {', '.join(duplicates)}")
    return TechnologyIndex(technologies)


# A project column that feeds a field. parts: the column holds a list whose entries are separate texts (summary
# and final report). split: the column holds entries such as keywords, kept apart so no phrase spans two of them.
# fallback: column read instead when this one is empty (scraper results from before the column existed).
@dataclass(frozen=True)
class Source:
    column: str
    parts: bool = False
    split: bool = False
    fallback: Optional[str] = None


FieldSources = Dict[str, List[Union[str, Source]]]


def _is_missing(value: Any) -> bool:
    return value is None or (isinstance(value, float) and math.isnan(value))


def _as_entries(value: Any) -> Optional[List[str]]:
    if isinstance(value, str):
        stripped = value.strip()
        if stripped.startswith("[") and stripped.endswith("]"):
            try:
                parsed = ast.literal_eval(stripped)
            except ValueError, SyntaxError:
                return None
            if isinstance(parsed, (list, tuple)):
                value = parsed
    if isinstance(value, (list, tuple)):
        return [str(entry) for entry in value if not _is_missing(entry) and str(entry).strip()]
    return None


def _source_texts(project: Dict[str, Any], source: Source) -> List[str]:
    value = project.get(source.column)
    if _is_missing(value):
        return []
    entries = _as_entries(value)
    if entries is None:
        text = str(value)
        if not text.strip():
            return []
        entries = [part for part in _KEYWORD_SPLIT.split(text) if part] if source.split else [text]
    elif source.split:
        entries = [part for entry in entries for part in _KEYWORD_SPLIT.split(entry) if part]
    if not entries:
        return []
    return entries if source.parts else [_ENTRY_SEPARATOR.join(entries)]


# Every text a field is read from. score_project counts the text with the most hits per field, so a German and
# an English version, or a title and the acronym repeating it, do not add up.
def project_texts(project: Dict[str, Any], field_sources: FieldSources) -> Dict[str, List[str]]:
    texts: Dict[str, List[str]] = {}
    for field_name, sources in field_sources.items():
        field_texts: List[str] = []
        for source in sources:
            source = source if isinstance(source, Source) else Source(source)
            found = _source_texts(project, source)
            if not found and source.fallback:
                found = _source_texts(project, Source(source.fallback, split=source.split))
            field_texts.extend(found)
        texts[field_name] = field_texts
    return texts


def _evidence(weight: float, count: int) -> float:
    # Repeated hits add less and less: 1 hit = weight, 2 = 1.69 × weight, 5 = 2.61 × weight.
    return weight * (1 + math.log(count)) if count > 0 else 0.0


def score_project(
    texts: Dict[str, List[str]], technologies: List[TechnologyTerms], weights: ScoreWeights
) -> Dict[str, Dict[str, Any]]:
    index = technologies if isinstance(technologies, TechnologyIndex) else TechnologyIndex(technologies)
    # (technology index, excluded?) -> field -> per text {term: count}
    per_text: Dict[Tuple[int, bool], Dict[str, List[Dict[str, int]]]] = {}
    forms: Dict[Tuple[int, str], set] = {}
    for field_name in FIELDS:
        for text in texts.get(field_name, []):
            hits, text_forms = index.find(text)
            for key, counts in hits.items():
                per_text.setdefault(key, {}).setdefault(field_name, []).append(counts)
            for key, surface in text_forms.items():
                forms.setdefault(key, set()).update(surface)

    result: Dict[str, Dict[str, Any]] = {}
    for tech_index in sorted({tech_index for tech_index, _ in per_text}):
        tech = index[tech_index]
        entry: Dict[str, Any] = {"label": tech.label}
        score = 0.0
        for excluded, sign, key_prefix in ((False, 1.0, "matches"), (True, -weights.excluded_multiplier, "excluded")):
            by_field = per_text.get((tech_index, excluded), {})
            found = {f: _sum_counts(by_field.get(f, [])) for f in FIELDS}
            counted = {f: max((sum(c.values()) for c in by_field.get(f, [])), default=0) for f in FIELDS}
            score += sign * sum(_evidence(weights.of(f), counted[f]) for f in FIELDS)
            entry[key_prefix] = found
            entry["counted" if not excluded else "countedExcluded"] = counted
        entry["score"] = round(score, 4)
        variants = {
            term: sorted(surface)
            for (i, term), surface in forms.items()
            if i == tech_index and any(s.casefold() != term.casefold() for s in surface)
        }
        if variants:
            entry["forms"] = variants
        result[tech.short] = entry
    return result


def _sum_counts(counts: List[Dict[str, int]]) -> Dict[str, int]:
    total: Dict[str, int] = {}
    for text_counts in counts:
        for term, count in text_counts.items():
            total[term] = total.get(term, 0) + count
    return total
