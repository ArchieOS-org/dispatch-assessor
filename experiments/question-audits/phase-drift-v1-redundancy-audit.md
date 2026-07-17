# Phase Drift v1 Question Redundancy Audit

Source: `/Users/aedev/dev/noah-replanning/services/timeline/evals/question_sets/phase-drift-v1.portable.yaml`

## Summary

The YAML contains 90 total entries:

- 81 prompt-bearing LLM questions
- 9 derived/non-prompt entries

Using the strict closed-enum classifier standard, 35 prompt-bearing questions are redundant, overly broad, or conflated. They should not be removed. Each should be replaced with a narrower `no | yes | unclear` evidence question that asks one observable thing.

Audit-pass counts:

| Pass | Count |
| --- | ---: |
| Semantic duplicate / umbrella overlap | 12 |
| BERT / NER separability | 22 |
| Workflow / milestone overlap | 34 |
| Strict closed-enum one-assessment review | 35 |

## Replacement Draft

These are one-for-one replacements to keep the primary prompt count stable while improving label separability.

| Existing question | Replacement name | Replacement question |
| --- | --- | --- |
| `valuation_visit` | `seller_valuation_visit_occurred` | Does this communication explicitly state that a seller or listing valuation visit occurred? |
| `price_agreed` | `listing_price_agreed_explicit` | Does this communication explicitly state that a listing price has been agreed? |
| `financing_qualification` | `funds_verification_discussed` | Does this communication mention proof of funds, source of down payment, gift letter, bank statement evidence, or cash-to-close verification? |
| `leasing_out_side` | `landlord_lease_out_role_explicit` | Does this communication explicitly identify the client as the landlord or owner leasing a property out? |
| `leasing_in_side` | `tenant_lease_in_role_explicit` | Does this communication explicitly identify the client as the tenant or lessee seeking to lease a property? |
| `listing_prep_stage` | `listing_copy_or_measurements_review` | Does this communication mention approving, editing, or correcting MLS remarks, listing description, feature-sheet copy, floor plan, or room measurements before publication? |
| `conditions_stage` | `condition_clause_discussed` | Does this communication explicitly mention a deal condition or contingency clause? |
| `representation_paperwork` | `representation_agreement_signed` | Does this communication explicitly state that a listing agreement, buyer representation agreement, or lease-listing representation agreement was signed? |
| `transaction_paperwork` | `ancillary_transaction_document_discussed` | Does this communication mention an amendment, addendum, schedule, notice, waiver form, or ancillary transaction document separate from the main agreement? |
| `lawyer_stage` | `lawyer_contact_info_exchanged` | Does this communication provide, request, or confirm lawyer, solicitor, paralegal, law clerk, or legal representative contact information for the transaction? |
| `possession_handover` | `final_walkthrough_before_possession` | Does this communication mention a final buyer or tenant walkthrough shortly before possession, occupancy, or move-in? |
| `admin_email` | `system_account_message` | Does this communication appear to be an account, system-generated, billing, or automated operational message rather than a human deal communication? |
| `client_timeline` | `client_timing_flexibility_explicit` | Does this communication explicitly state that a client is flexible or inflexible about timing without naming a specific date, deadline, or milestone? |
| `budget_or_price_range` | `affordability_limit_discussed` | Does this communication explicitly mention an affordability limit, payment limit, or maximum carrying cost? |
| `waiting_on_third_party` | `waiting_on_non_client_third_party` | Does this communication explicitly say progress is waiting on a non-client third party? |
| `appointment_scheduling` | `appointment_service_issue` | Does this communication mention a missed, late, no-show, cancelled, or access-failed appointment that created a service issue? |
| `document_completed` | `document_problem_or_correction_needed` | Does this communication say a document was rejected, incomplete, incorrect, expired, missing information, or needs correction? |
| `condition_risk` | `due_diligence_concession_discussed` | Does this communication mention a requested repair, credit, holdback, price adjustment, or seller concession arising from a due-diligence issue? |
| `financing_risk` | `cash_to_close_or_funds_problem` | Does this communication explicitly mention a down payment, funds, wire, deposit, cash-to-close, or affordability problem that could affect financing or closing? |
| `negotiation_signal` | `competitive_offer_strategy_signal` | Does this communication explicitly mention an escalation clause, bully offer, preemptive offer, best-and-final process, registered-offer count, or offer-presentation competition? |
| `relationship_temperature` | `negative_relationship_sentiment_explicit` | Does this communication explicitly show frustration, distrust, confusion, anxiety, dissatisfaction, or emotional escalation from a client or counterparty? |
| `referral_or_repeat_business` | `referral_or_introduction_explicit` | Does this communication explicitly mention a referral, introduction, recommendation, or another potential lead? |
| `mortgage_preapproval_signal` | `mortgage_preapproval_received` | Does this communication explicitly state that a mortgage pre-approval was issued or received? |
| `status_certificate` | `status_certificate_reviewed` | Does this communication explicitly state that a status certificate or condo document package was reviewed? |
| `title_document` | `title_search_discussed` | Does this communication explicitly reference a title search? |
| `photography_or_staging` | `listing_media_discussed` | Does this communication explicitly discuss listing photography, videography, virtual tour media, floor-plan media, or listing media delivery? |
| `signage_or_lockbox` | `lockbox_install_or_removal` | Does this communication explicitly discuss a lockbox install, lockbox removal, lockbox code, or lockbox access issue? |
| `home_inspection_event` | `home_inspection_scheduled` | Does this communication explicitly state that a home inspection appointment was booked or scheduled? |
| `appraisal_event` | `appraisal_ordered` | Does this communication explicitly state that a property appraisal was ordered? |
| `cleaning_or_moving` | `cleaning_or_junk_removal_discussed` | Does this communication explicitly discuss cleaning, junk removal, garbage removal, or disposal work tied to a property possession, move-in, or move-out? |
| `utilities_or_address_change` | `utility_transfer_discussed` | Does this communication explicitly discuss utility transfer, utility setup, utility cancellation, or utility account changes tied to the transaction or move-in? |
| `deadline_or_irrevocable` | `offer_irrevocable_deadline` | Does this communication explicitly state an irrevocable offer deadline or offer expiry time? |
| `mls_status_change` | `listing_status_change_reported` | Does this communication report a listing status change such as a price change, suspended, expired, back on market, or sold-conditional? |
| `lease_renewal_or_termination` | `lease_termination_notice_discussed` | Does this communication explicitly discuss a lease termination, N-form notice, notice to vacate, or end-of-term for an existing tenancy? |
| `key_or_access_arrangement` | `pre_occupancy_access_arranged` | Does this communication arrange pre-occupancy access before closing, possession, or lease start? |

## Optional Expansion Candidates

If the question set is allowed to grow later, these old questions are good candidates for splitting into multiple labels instead of one-for-one replacement:

| Existing question | Split candidates |
| --- | --- |
| `valuation_visit` | seller/listing valuation occurred; lease-out walkthrough occurred |
| `price_agreed` | listing price agreed; purchase price agreed; rent/lease price agreed |
| `financing_qualification` | buyer financing qualification; mortgage pre-approval; tenant screening/qualification |
| `listing_prep_stage` | listing paperwork prep; listing media prep; staging prep; MLS launch prep |
| `conditions_stage` | condition mentioned; condition waived/satisfied; condition still outstanding |
| `representation_paperwork` | seller listing agreement; buyer representation agreement; lease-listing agreement |
| `transaction_paperwork` | purchase agreement paperwork; lease agreement paperwork; closing paperwork; signature/DocuSign evidence |
| `lawyer_stage` | lawyer contact identified; legal handoff/review requested |
| `possession_handover` | key handoff; possession date; move-in/occupancy; lease handover |
| `client_timeline` | target date; deadline; urgency; move date; listing date; offer date; closing date; lease start date |
| `budget_or_price_range` | budget/range; list price target; rent target; affordability/payment limit; deposit amount; offer price |
| `appointment_scheduling` | appointment requested; appointment scheduled; rescheduled; confirmed; cancelled; availability requested |
| `document_completed` | document signed; submitted/uploaded; sent; received; reviewed |
| `condition_risk` | unresolved condition; condition extension; fulfillment issue; firm/close risk |
| `financing_risk` | mortgage approval risk; appraisal risk; lender delay; down payment/funds issue; affordability concern |
| `negotiation_signal` | counteroffer; concession; negotiation ask; leverage/threat; price change; negotiation deadline; negotiation recommendation |
| `relationship_temperature` | positive sentiment; negative sentiment; confusion; anxiety; urgency; dissatisfaction |
| `referral_or_repeat_business` | referral; repeat client; future business; testimonial; introduction; new lead |
| `mortgage_preapproval_signal` | pre-approval requested; pre-approval issued/received |
| `status_certificate` | status certificate requested; status certificate reviewed |
| `title_document` | title search; title insurance; transfer/deed |
| `photography_or_staging` | photography/videography; staging |
| `signage_or_lockbox` | signage; lockbox install/removal |
| `home_inspection_event` | inspection scheduled; inspection completed |
| `appraisal_event` | appraisal ordered; appraisal completed |
| `cleaning_or_moving` | cleaning; junk removal; movers |
| `utilities_or_address_change` | utility transfer; address change |
| `deadline_or_irrevocable` | irrevocable offer deadline; condition deadline; firm date/time |
| `mls_status_change` | price change; suspended/expired; back on market; sold-conditional |
| `lease_renewal_or_termination` | lease renewal; N-form notice; lease termination; end-of-term |
| `key_or_access_arrangement` | pre-occupancy access; lease key handoff |

## Top Overlap Pairs For Human Review

These pairs are not all replacement targets; they are the highest-risk semantic overlaps to review when finalizing a new prompt version.

| Pair | Why it overlaps |
| --- | --- |
| `conditions_stage` / `deal_now_firm` | Both can fire on condition waiver or firm-status language. |
| `condition_risk` / `financing_risk` | Financing condition problems are a subset of condition risk. |
| `transaction_paperwork` / `document_completed` | Both can fire on signed, sent, attached, or completed documents. |
| `representation_paperwork` / `listing_prep_stage` | Listing paperwork can be both representation paperwork and listing prep. |
| `offer_stage` / `lease_agreement_form` | Lease offer documents can look like offer-stage evidence. |
| `appointment_scheduling` / `home_inspection_event` | Home inspection booking is both an appointment and inspection event. |
| `appointment_scheduling` / `appraisal_event` | Appraisal booking is both an appointment and appraisal event. |
| `possession_handover` / `key_or_access_arrangement` | Key/access handoff is a narrower form of possession or occupancy handover. |
| `lease_renewal_or_termination` / `lost_stage` | Lease termination can look like a lost or ended lease workflow. |
| `relationship_temperature` / `client_objection` | Negative sentiment and explicit objection often co-occur but are not the same label. |

## Acceptance Criteria

- Each primary replacement is a single literal evidence check.
- Each primary replacement can be answered with only `no | yes | unclear`.
- No primary replacement asks the model to choose from a taxonomy.
- Replacements are draft-only and do not change the live question loader.
