"""Deterministic classifier rules.

Each rule returns either `None` (no opinion) or a `RuleHit`. A rule hit
carries the proposed role, a stable rule id (so we can audit which rule
fired), and an optional weight contribution. The cascade in `cascade.py`
aggregates hits per sender, picks the dominant role, and computes a
confidence from the number of independent rules that voted for it.

Rules live in three layers, applied in order:

1. **address_rules** — operate on `(handle, domain)` only. Fastest.
   Catches obvious cases (`noreply@*`, well-known firm domains).
2. **header_rules** — operate on a `dict[str, str | None]` of headers
   sampled from a few of the sender's messages. Catches `List-ID`,
   `Precedence: bulk`, `Auto-Submitted: auto-generated`.
3. **subject_rules** — operate on sample subject lines. Catches
   "Statement of Adjustments" → lawyer, "Inspection Report" → inspector.

This file is data-heavy on purpose: the rules ARE the configuration.
Edit lists here when you spot new patterns.
"""
from __future__ import annotations

import re
from dataclasses import dataclass

from . import taxonomy as t


@dataclass(frozen=True)
class RuleHit:
    rule_id: str          # stable id, recorded in role_signals
    role: str             # proposed role from taxonomy
    weight: float = 1.0   # contribution to confidence aggregation


# ---------------------------------------------------------------------
# Layer 1: address-level rules
# ---------------------------------------------------------------------

# Local-part patterns that almost always mean automated/bulk
_BULK_LOCALPARTS = (
    "noreply", "no-reply", "donotreply", "do-not-reply",
    "notification", "notifications", "alerts", "alert",
    "support", "info", "help", "contact", "contactus",
    "marketing", "news", "newsletter", "updates",
    "billing", "receipts", "invoice", "invoices",
    "bounces", "mailer-daemon", "postmaster",
    "mail", "hello", "team", "orders", "order",
    "shipment-tracking", "auto-confirm", "auto-reply",
    "lead", "leads", "showings", "showing",
    # Amazon / e-commerce style
    "account-update", "account-security", "auto-shipment",
    "digital-no-reply", "customer-reviews-messages",
    "ship-confirm", "order-update",
)

# Domains where everything is bulk_transactional regardless of localpart
_BULK_TRANSACTIONAL_DOMAINS = (
    "amazon.ca", "amazon.com", "amazon.co.uk",
    "google.com", "googleapis.com", "googlemail.com",
    "apple.com", "icloud.com",  # Apple system notifications (but real people use these too — see note)
    "ebay.com", "ebay.ca",
    "paypal.com", "paypal.ca",
    "etsy.com",
    "uber.com", "uber-mail.com", "uber.ca",
    "lyft.com",
    "airbnb.com",
    "spotify.com",
    "netflix.com",
    "ubereats.com", "doordash.com", "skipthedishes.com",
)
# Note: icloud.com / apple.com are double-edged — real users have
# personal addresses on them. We only classify if the LOCALPART is
# also bulk-shaped; see _classify_bulk_domain below.

_BULK_DOMAIN_PREFIXES = (
    "email.", "mail.", "news.", "newsletter.",
    "marketing.", "notifications.", "notification.",
    "list.", "lists.", "campaigns.", "campaign.",
    # Common ESP subdomain prefixes (sendgrid, mailgun, mandrill, etc.)
    "em.", "em1.", "em2.", "em3.", "em4.", "em5.",
    "e.",   # very common "e.<brand>.com" marketing subdomain
    "mg.", "send.", "sender.", "delivery.",
    "bounce.", "bounces.", "reply.", "noreply.",
    "info.", "alert.", "alerts.", "updates.",
    "trans.", "transactional.",
    "camail.",   # docusign Canadian ESP
)

_BULK_DOMAIN_SUFFIXES = (
    ".mailchimpapp.com", ".sendgrid.net", ".mailgun.org",
    ".amazonses.com", ".sparkpostmail.com", ".rsgsv.net",
    ".bounce.linkedin.com", ".bounce.twitter.com",
)

# Real-estate-tech bulk_transactional (eSignature, MLS feeds, RE
# boards, CRMs). These look very domain-y so a one-rule match at
# confidence 0.70 is fine.
_RE_TECH_DOMAINS = (
    "authentisign.com", "docusign.net", "docusign.com",
    "matrixmail.com", "northcentralmatrixmail.com",
    "trebnet.com", "omdreb.ca", "crea.ca",
    "skyslope.com", "lonewolfsystems.com",
    "chime.me", "chime-alert.com",   # CRM platform notifications
    "lofty.com", "lofty.me",
    "brokerbay.com",
    "interac.ca", "payments.interac.ca",
    "realmmlp.ca",
)

# Real estate brokerage domains seen so far. Extend as Noah confirms.
_REALTOR_DOMAINS = (
    "royallepage.ca", "kwregionalrealty.ca", "remax.ca",
    "century21.ca", "sutton.com", "ipro.realty",
    "everyavenue.ca",        # Duncan's previous brokerage
    "bhhstoronto.net",       # Berkshire Hathaway HomeServices
    "bhhsoakville.ca",
    "bhhsfranchise.com",
    "hsfranchise.com",       # BHHS franchise support
    "harveymccreery.com",    # Duncan's firm
    "aboutowne.com",
    "realm-global.com",
    "compass.com",
    "ryanserhant.com",       # Serhant brokerage / coaching
    "homelifelandmark.com", "homelife.ca",
    "hollywoodestates.com",
    "sfjgroup.com",
    "realtor.ca",            # MLS public-facing
)

# Known social platforms — usually transactional or notifications
_SOCIAL_DOMAINS = (
    "linkedin.com", "twitter.com", "facebookmail.com",
    "instagram.com", "tiktok.com", "youtube.com",
    "discord.com", "slack.com",
)

# News / media — general + real-estate-industry
_NEWS_DOMAINS = (
    "theglobeandmail.com", "nytimes.com", "substack.com",
    "thestar.com", "cbc.ca", "medium.com",
    "inman.com", "therealdeal.com", "realtor.com",
    "housingwire.com",
)

# Major Canadian banks (and the US ones Duncan might bank with).
# An email FROM a bank's domain is almost always transactional /
# statement / fraud alert — call it BANK so we can deprioritize
# downstream without lumping it with marketing noise.
_BANK_DOMAINS = (
    "rbc.com", "scotiabank.com", "td.com", "bmo.com",
    "cibc.com", "tangerine.ca", "simplii.com",
    "nationalbank.ca",
    "chase.com", "bankofamerica.com", "wellsfargo.com",
    "americanexpress.com", "amex.com",
)

# Heuristic suffix lists for the legal track
_LAW_DOMAIN_HINTS = ("law.", "lawyer", "legal", "barristers", "attorneys")


def address_rules(handle: str, domain: str | None) -> list[RuleHit]:
    """Return all hits triggered by handle/domain shape alone."""
    hits: list[RuleHit] = []
    local = handle.split("@", 1)[0] if "@" in handle else handle
    local_l = local.lower()
    dom = (domain or "").lower()

    # Self
    # NOTE: SELF aliases are configured separately (in cascade.py) so
    # different deployments don't have to edit this file.

    # Bulk localparts
    for p in _BULK_LOCALPARTS:
        if local_l == p or local_l.startswith(p + "+") or local_l.startswith(p + "-"):
            hits.append(RuleHit(f"localpart:{p}", t.BULK_TRANSACTIONAL, 0.7))
            break

    # Bulk domain shape
    for p in _BULK_DOMAIN_PREFIXES:
        if dom.startswith(p):
            hits.append(RuleHit(f"domain_prefix:{p}", t.BULK_MARKETING, 0.8))
            break
    for s in _BULK_DOMAIN_SUFFIXES:
        if dom.endswith(s):
            hits.append(RuleHit(f"domain_suffix:{s}", t.BULK_MARKETING, 0.9))
            break

    # Realtor brokerages
    for d in _REALTOR_DOMAINS:
        if dom == d or dom.endswith("." + d):
            hits.append(RuleHit(f"realtor_domain:{d}", t.REALTOR, 0.7))
            break

    # Real-estate-tech (MLS / eSign / CRM / payment infra)
    for d in _RE_TECH_DOMAINS:
        if dom == d or dom.endswith("." + d):
            hits.append(RuleHit(f"retech_domain:{d}", t.BULK_TRANSACTIONAL, 0.8))
            break

    # Banks
    for d in _BANK_DOMAINS:
        if dom == d or dom.endswith("." + d):
            hits.append(RuleHit(f"bank_domain:{d}", t.BANK, 0.8))
            break

    # Bulk-transactional brand domains (Amazon, Google APIs, Uber, etc.).
    # Skip Apple/iCloud since people have real addresses on those —
    # they're in the list as suffixes but require a bulk localpart shape.
    for d in _BULK_TRANSACTIONAL_DOMAINS:
        if dom == d or dom.endswith("." + d):
            # Apple/iCloud need a corroborating bulk-shape localpart;
            # everything else is bulk regardless of local-part.
            if d in ("apple.com", "icloud.com"):
                if any(local_l.startswith(p) for p in _BULK_LOCALPARTS):
                    hits.append(RuleHit(f"brand_domain:{d}", t.BULK_TRANSACTIONAL, 0.8))
            else:
                hits.append(RuleHit(f"brand_domain:{d}", t.BULK_TRANSACTIONAL, 0.9))
            break

    # Social
    for d in _SOCIAL_DOMAINS:
        if dom == d or dom.endswith("." + d):
            hits.append(RuleHit(f"social_domain:{d}", t.BULK_SOCIAL, 0.9))
            break

    # News
    for d in _NEWS_DOMAINS:
        if dom == d or dom.endswith("." + d):
            hits.append(RuleHit(f"news_domain:{d}", t.BULK_NEWS, 0.9))
            break

    # Legal hint
    for h in _LAW_DOMAIN_HINTS:
        if h in dom:
            hits.append(RuleHit(f"law_domain_hint:{h}", t.LAWYER, 0.5))
            break

    return hits


# ---------------------------------------------------------------------
# Layer 2: header rules
# ---------------------------------------------------------------------

def header_rules(headers: dict[str, str | None]) -> list[RuleHit]:
    """Each sender's representative header sample is passed in.

    `headers` is a flat dict of header name → value (we only look at a
    few well-known ones). Missing keys are tolerated.
    """
    hits: list[RuleHit] = []
    if not headers:
        return hits

    if headers.get("List-ID") or headers.get("List-Unsubscribe"):
        hits.append(RuleHit("header:List-*", t.BULK_MARKETING, 0.8))

    prec = (headers.get("Precedence") or "").lower()
    if prec in ("bulk", "list", "junk"):
        hits.append(RuleHit(f"header:Precedence={prec}", t.BULK_MARKETING, 0.8))

    auto = (headers.get("Auto-Submitted") or "").lower()
    if auto and auto != "no":
        hits.append(RuleHit(f"header:Auto-Submitted={auto}", t.AUTOMATED, 0.9))

    return hits


# ---------------------------------------------------------------------
# Layer 3: subject rules
# ---------------------------------------------------------------------

# Regex → role.  We compile once on import.
_SUBJECT_PATTERNS: list[tuple[re.Pattern[str], str, str]] = [
    # Lawyer / law-firm-admin
    (re.compile(r"statement of adjustments", re.I), t.LAWYER, "subject:soa"),
    (re.compile(r"title (search|insurance)", re.I), t.LAWYER, "subject:title"),
    (re.compile(r"closing (folder|package|documents)", re.I), t.LAWYER, "subject:closing"),
    (re.compile(r"trust ledger", re.I), t.LAWYER, "subject:trust_ledger"),
    (re.compile(r"\bSPIS\b|status certificate", re.I), t.LAWYER, "subject:spis"),
    # Inspector
    (re.compile(r"inspection (report|booking|appointment)", re.I), t.INSPECTOR, "subject:inspection"),
    # Appraiser
    (re.compile(r"appraisal (report|order|complete)", re.I), t.APPRAISER, "subject:appraisal"),
    # Mortgage / bank
    (re.compile(r"mortgage (commitment|approval|statement)", re.I), t.MORTGAGE_BROKER, "subject:mortgage"),
    (re.compile(r"pre[- ]?approval", re.I), t.MORTGAGE_BROKER, "subject:preapproval"),
    # Photographer
    (re.compile(r"photo(graphy|shoot|s ready)|listing photos", re.I), t.PHOTOGRAPHER, "subject:photos"),
    # Stager
    (re.compile(r"staging (quote|invoice|booking)", re.I), t.STAGER, "subject:staging"),
    # Condo
    (re.compile(r"status certificate|condo (corporation|fees|board)", re.I), t.CONDO_MANAGER, "subject:condo"),
    # Land registry / city
    (re.compile(r"land registry|teraview|parcel register", re.I), t.LAND_REGISTRY, "subject:registry"),
    (re.compile(r"\bMPAC\b|property assessment", re.I), t.MPAC, "subject:mpac"),
    # Bulk
    (re.compile(r"unsubscribe to stop", re.I), t.BULK_MARKETING, "subject:unsub_marker"),
    (re.compile(r"weekly digest|monthly newsletter", re.I), t.BULK_NEWS, "subject:digest"),
]


def subject_rules(subjects: list[str]) -> list[RuleHit]:
    """Aggregate subject patterns across a sender's sample messages.

    A rule that fires on at least one sample counts once.
    """
    hit_ids: dict[str, RuleHit] = {}
    for subj in subjects:
        if not subj:
            continue
        for pat, role, rid in _SUBJECT_PATTERNS:
            if rid in hit_ids:
                continue
            if pat.search(subj):
                hit_ids[rid] = RuleHit(rid, role, 0.6)
    return list(hit_ids.values())
