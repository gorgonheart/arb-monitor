"""CAIP-2 chain normalization, contract address casing, and multiplier symbol parsing."""

import hashlib
import re
from decimal import Decimal
from pathlib import Path

import yaml

from arb_monitor.models.asset import ChainInfo

_MULTIPLIER_RE = re.compile(r"^(10{3,})([A-Z0-9]{2,})$")
_SHORTHAND_MULTIPLIER_RE = re.compile(r"^(1M|100K|10K|1K)([A-Z0-9]{2,})$")
_SHORTHAND_MULTIPLIER_MAP: dict[str, Decimal] = {
    "1K": Decimal("1000"),
    "10K": Decimal("10000"),
    "100K": Decimal("100000"),
    "1M": Decimal("1000000"),
}
_PUNCT_WS_RE = re.compile(r"[\s\-_]+")
_B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
_B58_INDEX = {ch: idx for idx, ch in enumerate(_B58_ALPHABET)}


def _b58decode_check(value: str) -> bytes | None:
    """Decode a Base58Check string and validate its 4-byte double-SHA256 checksum."""
    if not value:
        return None
    num = 0
    for ch in value:
        idx = _B58_INDEX.get(ch)
        if idx is None:
            return None
        num = num * 58 + idx
    leading_zeros = len(value) - len(value.lstrip("1"))
    raw_body = b"" if num == 0 else num.to_bytes((num.bit_length() + 7) // 8, "big")
    raw = (b"\x00" * leading_zeros) + raw_body
    if len(raw) < 5:
        return None
    payload, checksum = raw[:-4], raw[-4:]
    digest = hashlib.sha256(hashlib.sha256(payload).digest()).digest()
    if digest[:4] != checksum:
        return None
    return payload


def _b58encode_check(payload: bytes) -> str:
    """Encode a raw payload into Base58Check with a 4-byte double-SHA256 checksum."""
    checksum = hashlib.sha256(hashlib.sha256(payload).digest()).digest()[:4]
    raw = payload + checksum
    num = int.from_bytes(raw, "big")
    chars: list[str] = []
    while num > 0:
        num, rem = divmod(num, 58)
        chars.append(_B58_ALPHABET[rem])
    leading_zeros = len(raw) - len(raw.lstrip(b"\x00"))
    return ("1" * leading_zeros) + "".join(reversed(chars))


def tron_base58_to_evm_hex(address: str) -> str | None:
    """Validate Tron Base58Check address and return 40-char lowercase EVM hex (no 0x/41)."""
    payload = _b58decode_check(address.strip())
    if payload is None or len(payload) != 21 or payload[0] != 0x41:
        return None
    return payload[1:].hex()


def tron_hex41_to_base58(address: str) -> str | None:
    """Convert a 41-prefixed 42-char hex (or 0x41-prefixed 44-char hex) to Tron Base58Check."""
    cleaned = address.strip()
    if cleaned.lower().startswith("0x"):
        cleaned = cleaned[2:]
    if len(cleaned) != 42 or not cleaned.lower().startswith("41"):
        return None
    try:
        payload = bytes.fromhex(cleaned)
    except ValueError:
        return None
    if len(payload) != 21 or payload[0] != 0x41:
        return None
    return _b58encode_check(payload)


def _canonical_alias_key(raw: str) -> str:
    """Normalize whitespace, case, and separator punctuation for chain alias matching."""
    return _PUNCT_WS_RE.sub("", raw.strip().upper())


class ChainRegistry:
    """Registry mapping vendor network aliases and CAIP-2 IDs to canonical ChainInfo."""

    def __init__(self, chains: dict[str, ChainInfo]) -> None:
        self.chains: dict[str, ChainInfo] = chains
        self._exact_map: dict[str, str] = {}
        self._collapsed_map: dict[str, str] = {}

        for chain_id, info in chains.items():
            candidates = [
                chain_id,
                info.name,
                info.dexscreener_id,
                info.geckoterminal_id,
                *info.aliases,
            ]
            for alias in candidates:
                stripped = alias.strip().upper()
                if stripped:
                    self._exact_map.setdefault(stripped, chain_id)
                collapsed = _canonical_alias_key(alias)
                if collapsed:
                    self._collapsed_map.setdefault(collapsed, chain_id)

    @classmethod
    def from_yaml(cls, path: Path) -> "ChainRegistry":
        """Load chain definitions from a YAML registry file."""
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        chain_entries = raw.get("chains", raw)
        chains = {
            chain_id: ChainInfo(chain_id=chain_id, **entry)
            for chain_id, entry in chain_entries.items()
        }
        return cls(chains=chains)

    def normalize_chain(self, raw_network: str) -> str | None:
        """Resolve a vendor network string or CAIP-2 ID to canonical CAIP-2 chain_id."""
        if not raw_network or not raw_network.strip():
            return None
        stripped = raw_network.strip().upper()
        if stripped in self._exact_map:
            return self._exact_map[stripped]
        collapsed_hit = self._collapsed_map.get(_canonical_alias_key(raw_network))
        if collapsed_hit is not None:
            return collapsed_hit
        # OKX fetch_currencies emits <COIN>-<CHAIN> labels (e.g. APE-ERC20, USDT-TRC20,
        # USDC-Solana, UNI-Arbitrum One). Retry alias lookup on the suffix after the first '-'.
        if "-" in stripped:
            _, suffix = stripped.split("-", 1)
            suffix = suffix.strip()
            if suffix:
                if suffix in self._exact_map:
                    return self._exact_map[suffix]
                return self._collapsed_map.get(_canonical_alias_key(suffix))
        return None

    def get_chain(self, chain_id: str) -> ChainInfo | None:
        """Look up ChainInfo by canonical CAIP-2 chain_id."""
        return self.chains.get(chain_id)


def normalize_contract_address(chain_id: str, address: str) -> str:
    """Normalize contract address casing per chain family (lowercase EVM, Base58Check Tron)."""
    cleaned = address.strip()
    if chain_id.startswith("eip155:"):
        return cleaned.lower()
    if chain_id.startswith("tron:"):
        converted = tron_hex41_to_base58(cleaned)
        if converted is not None:
            return converted
    return cleaned


def parse_multiplier_symbol(raw_symbol: str) -> tuple[Decimal, str]:
    """Split CEX lot multiplier prefixes like 1000PEPE or 1MBABYDOGE into (multiplier, base)."""
    upper = raw_symbol.strip().upper()
    match = _MULTIPLIER_RE.fullmatch(upper)
    if match:
        return Decimal(match.group(1)), match.group(2)
    short_match = _SHORTHAND_MULTIPLIER_RE.fullmatch(upper)
    if short_match:
        return _SHORTHAND_MULTIPLIER_MAP[short_match.group(1)], short_match.group(2)
    return Decimal("1"), upper
