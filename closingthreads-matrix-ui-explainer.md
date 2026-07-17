# ClosingThreads Matrix Assessment: Simple Explainer

ClosingThreads is intended to help understand what is happening inside real estate email conversations.

Instead of asking the model to make one big judgment, we break the problem into a structured matrix of deterministic questions. Each email, or nearby group of emails, is assessed against the same question set.

Each question has a trinary output:

- yes
- no
- uncertain

That gives us a consistent signal map for every conversation.

## The Basic Idea

Real estate conversations are messy. A client may mention a showing in one email, financing in another, a deposit later, and lawyer details after that.

A single message may not tell the whole story.

The matrix lets us look at many small pieces of evidence and ask:

- Is there buyer intent?
- Is there seller intent?
- Is this about a lease?
- Is there an offer?
- Are conditions being discussed?
- Is paperwork being prepared?
- Is money, a date, a property, or a lawyer mentioned?
- Is this actually unrelated, personal, marketing, or admin noise?

Each answer is small, but the pattern across the matrix can be meaningful.

## Why Trinary Answers

We do not want the system to force certainty where there is not enough evidence.

So every question can be answered as:

- **yes**: the email shows this signal
- **no**: the email does not show this signal
- **uncertain**: there may be a signal, but the evidence is not clear enough

This makes the system more careful. It can separate strong evidence from weak or ambiguous language.

## The Four Timelines

The goal is to understand whether a conversation appears to belong somewhere in one of four real estate sales-cycle timelines:

- selling a property
- buying a property
- leasing out a property
- leasing in a property

Each timeline has stages. For example, a conversation might be early interest, representation, showing, offer, conditions, deposit, closing, or possession.

The system is not just asking, "Is this a deal?"

It is asking:

> Which timeline does this conversation most likely belong to, and where in that timeline does the evidence place it?

## Matching Signals To Timelines

Once the matrix answers are produced, we can compare the pattern of yes/no/uncertain outputs against expected patterns for the four timelines.

This can be treated like a Bayesian-style matching problem:

- some answers increase the likelihood of a timeline match
- some answers decrease it
- uncertain answers carry less weight
- repeated adjacent signals can strengthen confidence
- conflicting signals can reduce confidence

For example, if the matrix sees property-specific language, buyer intent, showing language, financing, and offer discussion, that pattern may increase the likelihood that the conversation belongs in the buyer timeline.

If it sees listing paperwork, seller-side language, pricing, MLS, showings, and an offer received, that pattern may increase the likelihood that the conversation belongs in the seller timeline.

## Why Adjacent Emails Matter

One email may only contain part of the signal.

The useful pattern may appear across several nearby emails:

- one email mentions the property
- the next mentions paperwork
- another mentions a date
- another mentions a deposit or condition

By looking at adjacent emails, the system can see whether weak signals combine into a stronger event pattern.

This helps detect real estate events that unfold gradually across a thread instead of appearing in one perfect message.

## What The UI Is For

The UI is meant to show the assessment process in a way a person can inspect.

It should make it easy to see:

- which questions produced positive, negative, or uncertain answers
- which timeline the pattern appears to match
- which stage of that timeline may be active
- which nearby emails add supporting evidence
- where the system is uncertain or conflicted

The purpose is not to blindly automate actions.

The purpose is to make the reasoning visible, so we can understand why a conversation may be matching a point in one of the four timelines.

## Short Version

ClosingThreads uses a matrix of deterministic questions to turn messy real estate emails into structured yes/no/uncertain signals.

Those signals can then be compared against expected patterns in four real estate timelines using Bayesian-style matching.

The result is a more inspectable way to understand what appears to be happening in a conversation, where it may fit in the sales cycle, and which adjacent emails support that interpretation.
