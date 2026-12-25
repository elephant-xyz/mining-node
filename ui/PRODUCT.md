# Product

<!-- impeccable:product-schema 1 -->

Written from the operator's brief of 2026-12-25 without an interview (the operator was away). Lines marked _(inferred)_ are not confirmed.

## Platform

web

## Stack

Delegated: React, shadcn/ui and Tailwind built by Vite into static files, served by one small Node process that is already installed on every mining machine.

## Users

One operator who runs a mining node on a Mac and watches it for hours: from the machine itself, from a laptop over Tailscale, sometimes from a phone _(inferred)_.

## Product Purpose

Shows what the node is doing right now, how fast, when it will be done and what is wrong, and lets the operator act on it: start, stop and slow down or speed up counties. Success is that the operator no longer has to ask or SSH in to answer these questions.

## Positioning

It reads the node's own databases and state, so its numbers are the node's numbers. It never makes mining slower and keeps working when the node is down.

## Operating Context

15 or more counties at once, each with up to five data groups and several sources. Records move through the same stages everywhere: data source, prepare, transform, upload, publish. The operator thinks in rates (records per minute), queues, reject percentages, free disk space and deadlines.

## Capabilities and Constraints

- Live: nothing on the screen needs a reload.
- Never more than a light read load on the node's databases.
- County settings are YAML files applied by an explicit command. A wrong edit can restart work, so the interface says what a change does.
- Terms: county, data group, source, record, transform, reject, CAR, Atlas pull request.

## Brand Commitments

- Elephant colour scheme, taken from the lexicon site, and shadcn/ui components.
- Not overloaded with text or anything that does not help run the node.

## Evidence on Hand

A production node with 15 running counties and millions of records.

## Product Principles

1. Answer the question before it is asked: rate, time left, queue, space, errors.
2. Everything moves by itself.
3. A number leads to its cause: county, data group, source, error.
4. Nothing is shown because it is available, only because it is used.
5. The dashboard must cost the miner nothing noticeable.

## Accessibility & Inclusion

WCAG AA contrast in light and dark. Status is never colour alone.
