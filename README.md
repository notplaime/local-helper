# Local Helper

[中文](README.zh-CN.md) · [5.5 design](docs/5.5.md) · [Run locally](docs/mac.md) · [Acceptance](docs/5.5-验收.md)

**A private AI memory built on local models.**

Local Helper keeps a record of your life from your iPhone, Mac and Windows PC, with your permission. Local models reason over that record and organize it into memories. An AI can then know you well while your history stays on hardware you control.

> **Status: in development.** Version 5.5, on `main`, covers data collection and the archive. Memory plug-ins are in development and are not on `main` yet.

## Why local models

Models are replaced every few months. Your history should outlast them.

Local Helper stores your records separately from any model. When a better small model is released, you can run it on the same history that day. You get the improvement, and your records stay where they are.

## How it fits together

| Part | What it does | Status |
|---|---|---|
| Collectors | Save the records you allow on each device | On `main` |
| Archive | Keeps originals with their source, device and time, plus corrections, permissions, deletions and backups. Works without any model | On `main` |
| Memory plug-ins | Let local models reason over the archive and organize it into memories | In development |

Memory plug-ins are designed around three rules:

- You choose the local model and can replace it at any time.
- A plug-in reads only the records you allow. Every memory points back to the records behind it.
- You can turn a plug-in off or rebuild its memories. Your original records and corrections stay unchanged.

An early version ran its memory on a 35B Qwen model on a home PC. See the [December 2026 code](https://github.com/notplaime/local-helper/tree/258134b01276597841f0381d675d9c3ea816a4f6).

## What it records

Local Helper focuses on things that are hard to recover later. Collection starts with no permissions, and you allow each source yourself.

| Device | Records |
|---|---|
| iPhone | Visits reported by the OS, voice memos you record, written notes and corrections |
| Mac | Which app is in the foreground and when, observation gaps, written notes and corrections |
| Windows | Which app is in the foreground and when, and observation gaps |

It does not copy browsing, shopping or video histories, photo libraries, messages, mail, health data, calendars, Git history or assistant sessions.

Foreground activity does not show who was using the device, and a visit is only a partial observation. Notes can describe people in your own words and carry a short reference label, which the archive never resolves.

## Privacy

- Records are stored on hardware you control.
- Paired iPhone and Mac apps encrypt their traffic with Oblivious HTTP (RFC 9458) and HPKE.
- Collecting, keeping and viewing a record each need their own permission.
- You can delete records, and late uploads cannot bring them back.
- Originals and corrections stored by earlier versions remain subject to access controls, revocation and erasure.

## Use and upgrades

- Follow the [setup and upgrade guide](docs/mac.md). Update the server first, check [permissions](docs/authorization.md), then opt in on each device. Desktop observation uses a [separate collector](docs/desktop.md).
- Use the [local API](docs/protocol.md) to fetch records and originals or inspect coverage. Missing observations do not prove inactivity.
- Preview [erasure](docs/删除.md). Check the [backup inventory](docs/backup-inventory.md) and reconcile later deletions and revocations before any restored archive can be used. Never promote a rehearsal copy.
- Synthetic tests do not establish hardware permissions, battery usage, background availability or real six-month coverage.

[5.5 decision](docs/adr/0003-data-only-archive.md) · [Docs](docs/README.md) · [Milestone](https://github.com/notplaime/local-helper/milestone/1) · [Contributing](CONTRIBUTING.md)
