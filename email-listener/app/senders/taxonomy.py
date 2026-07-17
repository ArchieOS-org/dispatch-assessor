"""Role vocabulary used by `email_senders.inferred_role` and
`clients.role`.

These are *single* roles per sender — the schema stores one role
column. A friend who is also a lawyer picks one; if that becomes
limiting we'll promote to a `client_roles` join table later.

Confidence convention (`email_senders.role_confidence`):

    1.00  human-confirmed in /senders UI
    0.80  rule cascade matched ≥2 independent signals → auto-applied
    0.60  rule cascade matched 1 signal → auto-applied (overridable)
    0.50  LLM proposal → always queued for review
    0.00  no classifier opinion yet (NULL also OK)

Anything below 0.80 should be sortable to the top of the review UI.
"""
from __future__ import annotations

# --- The vocabulary -------------------------------------------------

# Noah (or whoever the user is). Outbound mail comes from here.
SELF = "noah"

# Counterparties on a real estate transaction
REALTOR = "realtor"             # other-side agent
REALTOR_ADMIN = "realtor_admin"  # an agent's assistant / brokerage admin
BUYER = "buyer"
SELLER = "seller"
LESSOR = "lessor"
LESSEE = "lessee"
APPLICANT = "applicant"
SPOUSE = "spouse"

# Legal track
LAWYER = "lawyer"
LAW_FIRM_ADMIN = "law_firm_admin"   # secretary/clerk/paralegal at a firm
PARALEGAL = "paralegal"
TITLE_INSURER = "title_insurer"

# Money track
MORTGAGE_BROKER = "mortgage_broker"
MORTGAGE_AGENT = "mortgage_agent"
BANK = "bank"
INSURANCE_AGENT = "insurance_agent"

# Trades / services
INSPECTOR = "inspector"
APPRAISER = "appraiser"
PHOTOGRAPHER = "photographer"
STAGER = "stager"
CONTRACTOR = "contractor"
CLEANER = "cleaner"
MOVER = "mover"

# Official / institutional
CITY_OFFICIAL = "city_official"
MPAC = "mpac"
LAND_REGISTRY = "land_registry"
CONDO_MANAGER = "condo_manager"

# Personal — not in scope for deal routing but worth identifying so we
# can deprioritize them.
FRIEND = "friend"
FAMILY = "family"

# Auto-classified noise
BULK_MARKETING = "bulk_marketing"
BULK_TRANSACTIONAL = "bulk_transactional"
BULK_SOCIAL = "bulk_social"
BULK_NEWS = "bulk_news"
AUTOMATED = "automated"

# Stuck
UNKNOWN = "unknown"


# --- Groupings ------------------------------------------------------

DEAL_RELEVANT: set[str] = {
    REALTOR, REALTOR_ADMIN, BUYER, SELLER, LESSOR, LESSEE,
    APPLICANT, SPOUSE,
    LAWYER, LAW_FIRM_ADMIN, PARALEGAL, TITLE_INSURER,
    MORTGAGE_BROKER, MORTGAGE_AGENT, BANK, INSURANCE_AGENT,
    INSPECTOR, APPRAISER, PHOTOGRAPHER, STAGER, CONTRACTOR,
    CLEANER, MOVER,
    CITY_OFFICIAL, MPAC, LAND_REGISTRY, CONDO_MANAGER,
}

BULK: set[str] = {
    BULK_MARKETING, BULK_TRANSACTIONAL, BULK_SOCIAL, BULK_NEWS, AUTOMATED,
}

PERSONAL: set[str] = {FRIEND, FAMILY, SELF}

ALL: set[str] = DEAL_RELEVANT | BULK | PERSONAL | {UNKNOWN}

ROLE_ALIASES: dict[str, str] = {
    "law_firm_assistant": LAW_FIRM_ADMIN,
    "legal_assistant": LAW_FIRM_ADMIN,
    "mortgage_broker": MORTGAGE_BROKER,
    "mortgage_agent": MORTGAGE_AGENT,
    "insurance_agent": INSURANCE_AGENT,
    "realtor_admin": REALTOR_ADMIN,
    "transaction_coordinator": REALTOR_ADMIN,
    "listing_coordinator": REALTOR_ADMIN,
    "city_official": CITY_OFFICIAL,
    "land_registry": LAND_REGISTRY,
    "condo_management": CONDO_MANAGER,
    "condo_manager": CONDO_MANAGER,
    "bulk_email": BULK_MARKETING,
    "newsletter": BULK_NEWS,
    "noreply": AUTOMATED,
    "no_reply": AUTOMATED,
}


# --- Confidence -----------------------------------------------------

CONFIDENCE_CONFIRMED = 1.00
CONFIDENCE_MULTI_RULE = 0.80
CONFIDENCE_SINGLE_RULE = 0.60
CONFIDENCE_LLM = 0.50
AUTO_APPLY_THRESHOLD = 0.60   # below this, leave inferred_role NULL


def is_deal_relevant(role: str | None) -> bool:
    return role in DEAL_RELEVANT


def is_bulk(role: str | None) -> bool:
    return role in BULK


def normalize_role(role: str | None) -> str | None:
    """Return a canonical taxonomy role, or None for unsupported labels."""
    if role is None:
        return None
    key = "_".join(str(role).strip().lower().replace("-", " ").split())
    if not key:
        return None
    if key in ALL:
        return key
    return ROLE_ALIASES.get(key)
