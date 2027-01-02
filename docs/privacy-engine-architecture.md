# Privacy Engine architecture and local data structures

**Status: Proposed** · [Story #145](https://github.com/shabi640/local-helper/issues/145) · [Epic #144](https://github.com/shabi640/local-helper/issues/144)

An assistant can draft a message for two people without sending their email addresses to a model. This proposal describes how an independent assistant could keep the addresses on the user's device, give the model distinct placeholders, and restore names or addresses for local display.

## Scope and Local Helper 5.5

[ADR 0003](adr/0003-data-only-archive.md) limits [Local Helper 5.5](5.5.md) to a personal archive. Permission to view an archive record does not authorize model processing or disclosure to another service. The assistant below has its own local state and **no connection to the archive**. All examples use synthetic input.

This proposal adds no data source, field, permission, model, or tool to 5.5. Any change to the archive's responsibilities would require a separate ADR confirmed by the repository owner.

## 1. System components

The proposed architecture keeps task management, memory, and access control on the user's device. The Privacy Engine operates independently of the large language model (LLM). The two Privacy Engine steps below use the same local component.

```mermaid
flowchart TB
    U[User] --> A[Agent Core]
    A <--> M[(Local Memory)]
    A --> G{Privacy Gateway}
    G -->|Deny| S[Stop]
    G -->|Pass through| I[Unified Model Interface]
    G -->|Replace PII| P["Privacy Engine: pseudonymize"]
    P --> I
    I --> L[Selected model]
    L --> R[Response Gateway]
    R -->|Text| D["Privacy Engine: check restoration"]
    D --> V[Local display]
    R -->|Proposed tool call| C[Agent Core reviews action]
    C -->|Authorized action| T[Tool Executor]
    T --> B[Local tools]
    T --> E{External Privacy Gateway}
    E -->|Deny| X[Stop external call]
    E -->|Approved fields| F[External API]
```

| Component | Responsibility |
| --- | --- |
| Agent Core | Maintains task state, assembles permitted context, and reviews proposed tool calls before execution. |
| Local Memory | Holds the assistant's own conversation history, preferences, and task state subject to the user's retention choices. |
| Privacy Gateway | Checks the destination, purpose, and current permissions for the complete request, including history and tool results. It allows unchanged input, requires pseudonymization, or blocks the request. |
| Unified Model Interface | Sends the approved payload to the selected on-device, self-hosted, or cloud model. A retry against a different backend requires a fresh gateway decision. |
| Response Gateway | Separates display text from proposed tool calls. It routes text through the restoration check and passes tool proposals to the Agent Core with pseudonyms intact. |
| Tool Executor | Runs authorized actions and returns results to the Agent Core. Any call that sends data off the device goes through the External Privacy Gateway, even if initiated by a local tool. |
| External Privacy Gateway | Checks each outgoing field against the authorized recipient and purpose. High-risk operations require explicit user consent. |

Model access, local display, and tool execution each require their own decision. If permission is missing or uncertain, the assistant blocks the affected operation. A failed replacement step must never fall back to sending the original request.

## 2. Privacy Engine

| Module | Input and output |
| --- | --- |
| PII detection | Takes the original text and returns entity types and zero-based, half-open Unicode code point ranges `[start, end)`. Candidate types include names, nicknames, locations, email addresses, and phone numbers. |
| Entity resolution | Maps each span to a local entity reference using context and confirmed aliases. Ambiguous mentions stay separate. |
| Pseudonymization | Assigns or reuses a conversation pseudonym for each reference and records the original text for this request. Only the approved payload reaches the model. |
| Restoration | Checks the user, conversation, request, and current permission before substituting text for local display. Unknown or unauthorized placeholders remain unchanged. |

## 3. Local data structures

### 3.1 Per-User Entity Registry

The registry assigns a stable local identifier to each entity approved for long-term retention.

| Property | Definition |
| --- | --- |
| Record | Local entity ID, entity type, canonical value, and confirmed aliases. |
| Scope | Each user has a separate registry. Stable entity IDs remain on the device. |
| Lifetime | Records persist across application restarts, subject to the user's retention permissions. |

### 3.2 Per-Conversation Bidirectional Hash Map

The engine assigns pseudonyms independently for each conversation and reuses them across turns within that conversation.

| Property | Definition |
| --- | --- |
| Forward index | Entity reference → conversation pseudonym |
| Reverse index | Conversation pseudonym → entity reference |
| Scope | Each map belongs to one user and one conversation. |
| Lifetime | Mapping records persist for the lifetime of the conversation. The engine rebuilds both in-memory indexes when the conversation reopens and removes the records and indexes when the conversation is deleted. |

### 3.3 Per-Request Restoration Map

The request map determines which pseudonyms the engine may restore in a response. Only replacements made in the current input are eligible. Replaying pseudonymized history gives no new permission to restore text.

| Property | Definition |
| --- | --- |
| Record | Pseudonyms inserted by the engine for this request, the original text they replaced, and the permitted scope of restoration. |
| Scope | Each map belongs to one user, one conversation, and one model request. |
| Lifetime | The map resides in memory until response processing completes or the request is canceled. |

Deletion and revocation invalidate affected restoration entries immediately, including those for in-flight responses. A conversation lookup alone cannot authorize restoration. The engine keeps stable IDs and all three mappings on the device.

## 4. Example for design review

The user allows the assistant to send pseudonymized text to a simulated model and restore the current input's addresses for local display. The user has not authorized email delivery. Each row describes expected behavior.

| Step | Input | Expected result |
| --- | --- | --- |
| First request | `Draft a note to lin@example.com and copy kai@example.org.` | The model receives `Draft a note to [EMAIL_1] and copy [EMAIL_2].` |
| Second request in the same conversation | `只保留 kai@example.org。` | The model receives `只保留 [EMAIL_2]。` The new restoration map contains only `[EMAIL_2]`. |
| Reply to the second request | `Keep [EMAIL_2] and remove [EMAIL_1].` | Local display shows `Keep kai@example.org and remove [EMAIL_1].` The first address stays hidden. |
| Tool proposal in the same reply | `send_email(to="[EMAIL_2]")` | The Agent Core rejects delivery. The permission to display the address grants no permission to send it. |

If the user cancels the second request before the reply arrives, the assistant discards the late reply. No restoration map remains for that request.

**Open questions.** How should the engine distinguish literal placeholder text from generated pseudonyms? How should it handle two different spellings of the same entity in one request? Until the mapping is unambiguous, the engine must withhold restoration. Detection can also miss sensitive spans. The example assumes correct spans and makes no claim about real-world detection accuracy or latency.
