"""PII detection + reversible redaction (M5 guardrails).

Patterns rewritten from the patterns studied across gowtham-source /
Pr1ncePS / Mounesh-S / Prahari (no code copied; all five Tomato repos are
unlicensed, Prahari is MIT but Java — we only adopted the *ideas*):
- Aadhaar with Verhoeff checksum (format alone false-positives on order ids).
- PAN, credit/debit card (Luhn), UPI handle, IFSC, Indian mobile (incl.
  +91 / trunk-0 / spaced forms), email.
- Devanagari digits (०-९) are normalised to ASCII *character-by-character*
  before detection (1:1 mapping, spans stay aligned with the original),
  so a phone written in Devanagari digits is still caught.
- Typed placeholders ([[PHONE_1]], [[AADHAAR_1]] ...) map back to the exact
  original substring. The mapping lives only for the request; logs and
  traces only ever store placeholder text.

Overlap resolution: specific formats first (AADHAAR/PAN/EMAIL/UPI/IFSC),
then CARD (checksum-backed), then PHONE last (broadest pattern).
"""
import copy
import re

# --------------------------------------------------------------------------
# checksum helpers
# --------------------------------------------------------------------------
_VERHOEFF_D = [
    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
    [1, 2, 3, 4, 0, 6, 7, 8, 9, 5],
    [2, 3, 4, 0, 1, 7, 8, 9, 5, 6],
    [3, 4, 0, 1, 2, 8, 9, 5, 6, 7],
    [4, 0, 1, 2, 3, 9, 5, 6, 7, 8],
    [5, 9, 8, 7, 6, 0, 4, 3, 2, 1],
    [6, 5, 9, 8, 7, 1, 0, 4, 3, 2],
    [7, 6, 0, 4, 3, 2, 1, 9, 8, 5],
    [8, 7, 1, 0, 4, 3, 2, 6, 9, 5],
    [9, 8, 2, 1, 0, 5, 6, 7, 4, 3],
]
_VERHOEFF_P = [
    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
    [1, 5, 7, 6, 2, 8, 3, 0, 9, 4],
    [5, 8, 0, 3, 7, 9, 6, 1, 4, 2],
    [8, 9, 1, 6, 0, 4, 3, 5, 2, 7],
    [9, 4, 5, 3, 1, 2, 6, 8, 7, 0],
    [4, 2, 8, 6, 5, 7, 3, 9, 0, 1],
    [2, 7, 9, 3, 8, 0, 6, 4, 1, 5],
    [7, 0, 4, 6, 9, 1, 3, 2, 5, 8],
]


def verhoeff_valid(digits: str) -> bool:
    c = 0
    for i, ch in enumerate(reversed(digits)):
        c = _VERHOEFF_D[c][_VERHOEFF_P[i % 8][int(ch)]]
    return c == 0


def _luhn_valid(digits: str) -> bool:
    total = 0
    for i, ch in enumerate(reversed(digits)):
        n = int(ch)
        if i % 2 == 1:
            n *= 2
            if n > 9:
                n -= 9
        total += n
    return total % 10 == 0


# --------------------------------------------------------------------------
# detectors (run on digit-normalised text)
# --------------------------------------------------------------------------
_DEVA = {0x966 + i: str(i) for i in range(10)}  # ०-९ -> 0-9, 1:1 chars


def normalize_digits(text: str) -> str:
    """Devanagari digits -> ASCII, same length so spans align."""
    return text.translate(_DEVA)


_EMAIL = re.compile(r"\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b")
_AADHAAR = re.compile(r"(?<![\d])(\d{4})[\s\-]?(\d{4})[\s\-]?(\d{4})(?![\d])")
_PAN = re.compile(r"(?<![A-Za-z0-9])[A-Za-z]{5}[0-9]{4}[A-Za-z](?![A-Za-z0-9])")
_IFSC = re.compile(r"(?<![A-Za-z0-9])[A-Z]{4}0[A-Z0-9]{6}(?![A-Za-z0-9])")
_UPI = re.compile(r"(?<![\w.\-])[A-Za-z0-9._\-]{2,}@[a-z]{2,}(?![\w.\-])(?!\.[A-Za-z]{2,})")
_CARD = re.compile(r"(?<![\d])\d[\d\s\-]{11,22}\d(?![\d])")
# Indian mobile: optional +91 / 91 / 0 prefix, 10 digits from 6-9, optional
# single separator after the 5th digit.
_PHONE = re.compile(
    r"(?<![\d])(?:\+91[\s\-]?|91[\s\-](?=\d{5})|0)?[6-9](?:\d[\s\-]?){4}\d{5}(?![\d])")


def _aadhaar_ok(m: re.Match) -> bool:
    digits = m.group(1) + m.group(2) + m.group(3)
    return digits[0] in "23456789" and verhoeff_valid(digits)


def _card_ok(m: re.Match) -> bool:
    digits = re.sub(r"\D", "", m.group(0))
    return 13 <= len(digits) <= 19 and _luhn_valid(digits)


# Spoken-aloud digits (idea adopted from a competitor gateway, rewritten
# here): "nau aath saat ..." / "nine eight seven ..." / Devanagari number
# *words* (not digits) spelling out a phone number. Conservative by design:
# only a full 10-digit sequence (>=7 tokens, allowing "double" repeats)
# whose digits form a valid Indian mobile is redacted — ordinary counting
# talk ("one two three") is far below that bar.
_SPOKEN_DIGITS = {
    "zero": "0", "shunya": "0", "sunna": "0", "oh": "0",
    "one": "1", "ek": "1",
    "two": "2", "do": "2",
    "three": "3", "teen": "3",
    "four": "4", "chaar": "4", "char": "4",
    "five": "5", "paanch": "5", "panch": "5",
    "six": "6", "chhe": "6", "cheh": "6",
    "seven": "7", "saat": "7", "sath": "7",
    "eight": "8", "aath": "8", "ath": "8",
    "nine": "9", "nau": "9",
    "\u090f\u0915": "1", "\u0926\u094b": "2", "\u0924\u0940\u0928": "3",
    "\u091a\u093e\u0930": "4", "\u092a\u093e\u0901\u091a": "5",
    "\u092a\u0902\u091a": "5", "\u091b\u0939": "6", "\u0938\u093e\u0924": "7",
    "\u0906\u0920": "8", "\u0928\u094c": "9", "\u0936\u0942\u0928\u094d\u092f": "0",
}
_SPOKEN_TOKEN = re.compile(r"[A-Za-z]+|[\u0900-\u097F]+")
_SPOKEN_GAP = re.compile(r"[\s,\-]*")


def _spoken_phone_candidates(norm: str):
    """Yield (start, end) spans of spoken 10-digit mobile numbers."""
    toks = [(m.group(0).lower(), m.start(), m.end())
            for m in _SPOKEN_TOKEN.finditer(norm)]
    out = []
    i = 0
    while i < len(toks):
        digits: list[str] = []
        j = i
        start = end = None
        while j < len(toks):
            word, s, e = toks[j]
            prev_end = toks[j - 1][2] if j > i else s
            if j > i and not _SPOKEN_GAP.fullmatch(norm[prev_end:s]):
                break
            if word == "double" and j + 1 < len(toks) and toks[j + 1][0] in _SPOKEN_DIGITS:
                d = _SPOKEN_DIGITS[toks[j + 1][0]]
                digits += [d, d]
                if start is None:
                    start = s
                end = toks[j + 1][2]
                j += 2
                continue
            if word not in _SPOKEN_DIGITS:
                break
            digits.append(_SPOKEN_DIGITS[word])
            if start is None:
                start = s
            end = e
            j += 1
        ds = "".join(digits)
        core = ds[2:] if len(ds) == 12 and ds.startswith("91") else ds
        core = core[1:] if len(core) == 11 and core.startswith("0") else core
        if len(core) == 10 and core[0] in "6789" and start is not None:
            out.append((start, end))
            i = j
        else:
            i += 1
    return out


# Spoken email: "rahul dot kumar at gmail dot com" (idea adopted, rewritten).
_SPOKEN_EMAIL = re.compile(
    r"\b[A-Za-z0-9]+(?:\s+(?:dot|\.)\s*[A-Za-z0-9]+)*\s+at\s+"
    r"[A-Za-z0-9]+(?:\s+(?:dot|\.)\s*[A-Za-z0-9]+)+\b", re.IGNORECASE)


def _spoken_email_ok(m: re.Match) -> bool:
    words = m.group(0).lower().split()
    if "at" not in words:
        return False
    domain = words[words.index("at") + 1:]
    tld = domain[-1] if domain else ""
    return "dot" in domain and tld.isalpha() and 2 <= len(tld) <= 4


def _phone_ok(m: re.Match) -> bool:
    digits = re.sub(r"\D", "", m.group(0))
    if digits.startswith("91") and len(digits) == 12:
        digits = digits[2:]
    elif digits.startswith("0") and len(digits) == 11:
        digits = digits[1:]
    return len(digits) == 10 and digits[0] in "6789"


# (priority, type, regex, validator-or-None) — lower priority value wins overlap
_DETECTORS = [
    (0, "EMAIL", _EMAIL, None),
    (0, "AADHAAR", _AADHAAR, _aadhaar_ok),
    (0, "PAN", _PAN, None),
    (0, "IFSC", _IFSC, None),
    (0, "UPI", _UPI, None),
    (1, "CARD", _CARD, _card_ok),
    (2, "PHONE", _PHONE, _phone_ok),
]


def find_pii(text: str) -> list[tuple[int, int, str]]:
    """Return [(start, end, TYPE)] on the ORIGINAL text, non-overlapping."""
    norm = normalize_digits(text)
    candidates = []
    for prio, typ, rx, check in _DETECTORS:
        for m in rx.finditer(norm):
            if check is not None and not check(m):
                continue
            candidates.append((m.start(), prio, -(m.end() - m.start()),
                               m.end(), typ))
    for s, e in _spoken_phone_candidates(norm):
        candidates.append((s, 1, -(e - s), e, "PHONE"))
    for m in _SPOKEN_EMAIL.finditer(norm):
        if _spoken_email_ok(m):
            candidates.append((m.start(), 1, -(m.end() - m.start()), m.end(), "EMAIL"))
    candidates.sort()
    accepted: list[tuple[int, int, str]] = []
    occupied_end = -1
    for start, _prio, _neglen, end, typ in candidates:
        if start < occupied_end:      # overlaps the last accepted span
            continue
        accepted.append((start, end, typ))
        occupied_end = end
    return accepted


def has_pii(text: str) -> bool:
    return bool(find_pii(text))


# --------------------------------------------------------------------------
# redactor
# --------------------------------------------------------------------------
_PLACEHOLDER = re.compile(r"\[\[[A-Z]+_\d+\]\]")


class Redactor:
    """Per-request redaction state: placeholder -> original substring."""

    def __init__(self) -> None:
        self.mapping: dict[str, str] = {}
        self._by_value: dict[tuple[str, str], str] = {}
        self._counters: dict[str, int] = {}
        self.found: list[str] = []

    def _placeholder(self, typ: str, value: str) -> str:
        key = (typ, value)
        if key in self._by_value:
            return self._by_value[key]
        self._counters[typ] = self._counters.get(typ, 0) + 1
        ph = f"[[{typ}_{self._counters[typ]}]]"
        self._by_value[key] = ph
        self.mapping[ph] = value
        return ph

    def redact(self, text: str) -> str:
        if not text:
            return text
        spans = find_pii(text)
        if not spans:
            return text
        out = []
        pos = 0
        for start, end, typ in spans:
            out.append(text[pos:start])
            original = text[start:end]
            ph = self._placeholder(typ, original)
            if typ not in self.found:
                self.found.append(typ)
            out.append(ph)
            pos = end
        out.append(text[pos:])
        return "".join(out)

    def restore(self, text: str) -> str:
        if not text or not self.mapping:
            return text
        # longest placeholder first so [[PHONE_10]] beats [[PHONE_1]]
        for ph in sorted(self.mapping, key=len, reverse=True):
            if ph in text:
                text = text.replace(ph, self.mapping[ph])
        return text

    # -- structured payloads ------------------------------------------------
    def redact_messages(self, messages) -> list:
        new = copy.deepcopy(messages)
        for msg in new:
            if isinstance(msg, dict):
                self._redact_any(msg.get("content"))
                msg["content"] = self._redact_any(msg.get("content"))
                for tc in msg.get("tool_calls") or []:
                    fn = (tc or {}).get("function") or {}
                    if isinstance(fn.get("arguments"), str):
                        fn["arguments"] = self.redact(fn["arguments"])
        return new

    def _redact_any(self, content):
        if isinstance(content, str):
            return self.redact(content)
        if isinstance(content, list):
            for part in content:
                if isinstance(part, dict) and isinstance(part.get("text"), str):
                    part["text"] = self.redact(part["text"])
            return content
        return content

    def restore_response(self, resp: dict) -> dict:
        if not self.mapping or not isinstance(resp, dict):
            return resp
        for choice in resp.get("choices") or []:
            msg = (choice or {}).get("message") or {}
            if isinstance(msg.get("content"), str):
                msg["content"] = self.restore(msg["content"])
            for tc in msg.get("tool_calls") or []:
                fn = (tc or {}).get("function") or {}
                if isinstance(fn.get("arguments"), str):
                    fn["arguments"] = self.restore(fn["arguments"])
        return resp

    def new_stream_restorer(self) -> "StreamRestorer":
        return StreamRestorer(self)


class StreamRestorer:
    """Restores placeholders in streamed text where a placeholder may be
    split across chunks ('[[PHO' | 'NE_1]] ...'). Holds back only the
    trailing partial-placeholder suffix; everything else flows immediately."""

    def __init__(self, redactor: Redactor) -> None:
        self._r = redactor
        self._buf = ""

    def feed(self, text: str) -> str:
        if not self._r.mapping:
            return text
        self._buf += text
        buf = self._buf
        # emit everything up to the end of the last complete placeholder
        last_end = -1
        for m in _PLACEHOLDER.finditer(buf):
            last_end = m.end()
        idx = buf.rfind("[[")
        if last_end >= 0:
            emit, self._buf = buf[:last_end], buf[last_end:]
            return self._r.restore(emit)
        if idx >= 0 and _looks_partial(buf[idx:]):
            emit, self._buf = buf[:idx], buf[idx:]
            return self._r.restore(emit)
        self._buf = ""
        return self._r.restore(buf)

    def flush(self) -> str:
        out, self._buf = self._r.restore(self._buf), ""
        return out


def _looks_partial(s: str) -> bool:
    # suffix like '[[', '[[PHO', '[[PHONE_1', '[[PHONE_1]' — could still
    # complete into a placeholder once later chunks arrive.
    return re.fullmatch(r"\[\[[A-Z_]*\d*\]?\]?", s) is not None


def redact_for_log(text: str) -> str:
    """Stateless redaction for logs/traces (mapping discarded)."""
    if not text:
        return text
    return Redactor().redact(text)
