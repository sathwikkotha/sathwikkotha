# Sathwik Kotha

**AI Systems Engineer** — Production Multi-Tenant LLM Systems, Agentic Tool-Calling & Evaluation-Driven RAG  
`Java / Spring Boot (Reactor Netty SSE)` · `Python (FastAPI)` · `Qdrant` · `OpenAI Responses API` · `Offline & CI Eval Harnesses`

[LinkedIn](https://www.linkedin.com/in/sathwik-kotha-53573522b/) · `sathwikkotha2003@gmail.com` · [CodeSeek (Open Source)](https://github.com/sathwikkotha/CodeSeek)

---

## 1. TrueCore AI Assist — Enterprise Multi-Tenant AI Assistant *(Owned Sole Architect @ Truerize IQ)*

Built and own end-to-end across **Java / Spring Boot (`WebClient` reactive SSE)**, **Qdrant vector/keyword RAG**, **React**, and an **offline black-box evaluation harness** — serving **15,000+ monthly queries** across **28 organizational roles** and **130+ permission-scoped tools** with **<1.5s streaming TTFT** and **<4.2s multi-tool resolution**.

```mermaid
flowchart LR
    UI["React Client<br/>JWT-Scoped History · Blob Downloads"] -->|"POST /api/ai/chat (SSE)"| GW["Rate Limiter (30/hr) +<br/>Pooled Company Budget Guard"]
    GW --> RBAC["Effective Role (Acting Head) +<br/>Org-Tree Scope + Module Matrix"]
    RBAC --> CACHE["Byte-Identical Static Prefix<br/>(Prompt Cache) + 3-Turn Window"]
    CACHE --> LLM["Netty WebClient SSE Loop<br/>(Max 8 Rounds · Parallel Tools)"]
    LLM -->|"boundedElastic Thread Hop<br/>(Restored Tenant/Security Context)"| EXEC["Server-Side Tool Gate<br/>(37 Mutating Tools Require confirmed:true)"]
    EXEC --> QDRANT["Qdrant Per-Tenant Collections<br/>(1536d Dense + MatchText Scroll)"]
    EXEC --> MYSQL["Multi-Tenant MySQL<br/>(Payroll · Attendance · Org Tree)"]
    LLM -->|"High-Risk Synthesis Tools"| CRITIC["Secondary Critic Pass<br/>(verifyDraft)"]
    CRITIC --> UI
```

### Headline Impact
- **Zero-Leakage Multi-Tenancy:** Physical per-tenant Qdrant collections (`kb_tenant_<code>` + `kb_global`), org-tree hierarchy enforcement, and **500+ automated adversarial CI assertions** (**0% cross-tenant leakage**).
- **Safety & Factuality:** Server-enforced two-phase confirmation across **37 mutating tools**, prompt-injection context fencing (`<<<KB_CONTEXT>>>`), and a secondary critic pass (**-40% ungrounded citations**).
- **Cost & Latency Engineering:** Static per-role prompt prefix caching (**-50% cached input billing**, **-65% payload size**), pooled company monthly token budgets (**-35% redundant spend**), and a **62-scenario** black-box model-swap harness (**96.8% baseline**, qualifying up to **60% inference cost savings**).

<details>
<summary><strong>Production Edge Cases Solved (Click to expand deep-dive engineering notes)</strong></summary>

#### A. Reactive Streaming, Thread-Boundary Context & Network Reliability
- **Reactor / Netty ThreadLocal Context Loss:** Streaming SSE hops off the servlet thread onto Reactor Netty and `Schedulers.boundedElastic()` (since blocking JDBC/Qdrant/OpenAI calls are forbidden on Netty event-loop threads). Captured `TenantContext` and `SecurityContext` on the servlet thread, restored both inside `runToolsAndContinue()` and `persistUsage()`, and cleared both in `finally` blocks so queries and usage logs never hit the wrong tenant schema.
- **Orphaned Upstream OpenAI Billing on Client Disconnect:** Closing or reloading a browser tab completed `SseEmitter` without cancelling the upstream `Flux`, leaving OpenAI streams running and billing tokens. Wired `emitter.onCompletion`, `onTimeout` (`300s`), and `onError` directly to `subscription::dispose`.
- **Silent NAT/Firewall `"Connection reset"` & Hung Streams:** Configured custom `ConnectionProvider` pools (`20s` max idle, `5m` max lifetime, `30s` background eviction) and `120s` response timeouts on OpenAI `WebClient` clients.
- **256 KB WebClient Buffer Silent `200 OK` Failure:** Batching `96 × 1,536`-dim float embeddings exceeded WebClient's 256 KB default codec limit, surfacing `DataBufferLimitException` wrapped as a `200 OK` `WebClientResponseException` on multi-chunk PDF uploads; fixed with a `16 MB` codec buffer.
- **Unspaced Scanned PDF Token Overflow:** Bounded single unspaced PDF paragraphs to `1,600` chars (~400 tokens, `240`-char sentence-aware overlap) in `DocumentChunkingService` so scanned/exported PDFs without blank-line breaks never exceed OpenAI's 8,192-token per-input limit.

#### B. Multi-Tenant Isolation, RBAC & Tool-Execution Guardrails
- **Platform-Admin Impersonation Cross-Tenant Leak:** `kb_documents` is a per-schema-cloned table; previously, a `GLOBAL_ADMIN` impersonating a tenant could read/write/delete inside that tenant's schema and `kb_tenant_<code>` collection (including `docId` collisions). Forced platform roles unconditionally onto `kb_global` + explicit global-schema DB execution (`inGlobalSchema`), verified by dedicated leakage tests, while allowing a controlled **one-way `SUPER_ADMIN`-only `PRODUCT_INFO` broadcast** with verbatim `highlight` preservation (bypassing `800`-char snippet truncation).
- **Dynamic Acting-Head Role & Unified Org-Tree Scope:** Resolved temporary acting department heads via `effectiveRole(user)` (`DepartmentCoverageService`) and replaced brittle free-text `teamLeader` lookups with recursive descendant-tree resolution (`HierarchyService` + `AiAccessScopeService`: `SELF` / `HIERARCHY` / `COMPANY` / `PLATFORM`).
- **Self-Service vs. Module-Matrix Conflict:** Filtered tool exposure dynamically via Super Admin `ModulePermissionMatrixCache`, while carving out self-service endpoints (`get_my_payslip`) where the REST API enforces record-level `@resourceGuard` rather than a company-wide `PAYROLL` module gate.
- **Server-Side Two-Phase Confirmation & Selective Auditing:** Prompt-only "confirm before acting" proved insufficient under adversarial evals. Injected a required `confirmed` boolean into all **37 mutating tool schemas** and enforced `confirmed == true` in `AiToolExecutor.execute()` before dispatch or audit logging — keeping read-only lookups out of audit logs so they don't drown mutating audit trails.
- **Unavailable-Action Hallucinated Confirmation Bug:** Evals caught a `Finance Manager` (lacking `create_announcement`) asking the user to *"please confirm..."* with `[[AWAITING_CONFIRMATION]]`. Closed by filtering mutating rules per role and adding an explicit decline directive when a requested capability isn't in the role's tool set.
- **Deterministic Smalltalk vs. Confirmation Trap:** Used an exact-match `SMALL_TALK_WHITELIST` (never an LLM classifier) that explicitly *excludes* confirmation replies (`yes`, `ok`, `sure`, `great`, etc.) and checks `isPendingActionConfirmation()` via both a hidden `[[AWAITING_CONFIRMATION]]` token and a conservative regex so polite replies never strip tools mid-confirmation.
- **Bounded Tool Recursion:** Capped tool-call loops at `MAX_TOOL_ROUNDS = 8` with graceful user handoff.

#### C. RAG Grounding, Payroll Domain Accuracy & Cost Engineering
- **Hybrid Qdrant Retrieval & Tenant-Role Caching:** Paired `1,536`-dim cosine search with Qdrant `/points/scroll` `MatchText` keyword search scored at the vector floor so short statutory acronyms (`"PF"`, `"ESI"`) surface without outranking stronger semantic hits; cached FAQs per `tenant:role:query` (`@Cacheable`) and evicted on ingest/delete.
- **Prompt-Injection Fencing & Secondary Critic Pass:** Wrapped retrieved KB chunks in `<<<KB_CONTEXT>>>` delimiters and held streaming on high-risk synthesis tools (`search_knowledge_base`, `get_company_trends`, `get_executive_overview`, `get_attention_items`) until `verifyDraft()` strips unsupported claims — while separately persisting `verifierModel` token usage.
- **Payroll & Attendance Domain Alignment:** Replaced loose substring status matching that miscounted `PARTIAL` (<2h) days as Present (when the payroll engine charges a full day of LOP), dropped `COMPENSATION_OFF`/`HOLIDAY_WORK`/`ON_BREAK`, and reported `Late = 0` (since late logins are colored `"FULL"` with a separate `lateLogin` flag). Grounded TDS vs. PF explanations directly on `PayrollService` (attendance-prorated manual TDS vs. wage-ceiling-capped rate-derived PF), separated RBAC `Role:` from free-text `Designation:`, and restricted employee F&F visibility to `APPROVED`/`PAID` only.
- **Prompt Caching, Pooled Budgets & Frontend Isolation:** Preserved byte-identical per-role instruction prefixes (`store: true`, user/date/memory/recap strictly at tail), compressed older turns into deterministic `150`-char recaps beyond a 3-turn verbatim window + 30-day Redis memory, enforced pooled `headcount × rate` company budgets with a `4.0×` per-user backstop (`AiMonthlyBudgetGuard`), scoped browser `localStorage` transcripts per `${tenantCode}:${userId}` (purging legacy flat keys), and replaced raw links (`401` under Bearer auth) with `[[DOWNLOAD|label=...|path=...]]` authenticated `fetch -> blob` buttons.

</details>

---

## 2. [CodeSeek](https://github.com/sathwikkotha/CodeSeek) — Agentic RAG Code-Search Engine *(Open Source)*

> Semantic code search over real repositories: an LLM agent searches, follows symbol definitions, and reads source directly before writing an answer with **deterministically filesystem-verified `repo/path:start-end` citations**.

- **AST & Tree-Sitter Chunking + Comment Rescue:** Python (`ast.parse`) and JS/TS (Tree-sitter GLR) emit class overview chunks (signatures + fields) plus per-method chunks (`MAX_CHUNK_TOKENS = 400`, `10%` overlap splits). Implemented `_leading_comment()` because Python `ast` drops `#` comments above functions/decorators, recovering natural-language intent.
- **Hybrid Search, Prose-Bias Diagnosis & RRF Recovery:** Built identifier fast-path routing (`_looks_like_identifier` → exact `find_by_symbol`), over-fetch pooling (`fetch_k = max(top_k*3, 30)`), and surgical `doc#0` README-overview damping (`0.85`). Diagnosed MS MARCO cross-encoder prose bias demoting typed code under README chunks (`MRR 1.000 -> 0.803`) and recovered **MRR to `1.000`** via **Reciprocal Rank Fusion (`k=60`)**.
- **28-Question A/B Benchmarks & CI Quality Gate:** Shipped AST/JSDoc comment enrichment (`MRR 0.608 -> 0.623`, `Recall@10 0.929 -> 0.964`) while rejecting BM25 pool re-scoring (`MRR 0.614`) and HyDE query expansion (`MRR 0.578`) due to semantic drift. Enforced `Recall@5 >= 0.90` & `MRR >= 0.85` on every push in GitHub Actions (`scripts/eval_gate.py`).
- **Agent Bounds, Security & Load Testing:** Capped tool outputs to `8,000` chars (`search_code` / `follow_symbol` / `read_file`) to prevent quadratic token growth across `8` loop iterations, confined `read_file` against path traversal (`is_relative_to`), separated cached vs. uncached token billing, verified citations deterministically against disk (`verify.py`), and load-tested **13,014 chunks across 6 public repos** (`UUID5` idempotent upserts), proving fixed per-query embedding/rerank latency dominates corpus size.

---

## Technical Stack

- **LLM & RAG Systems:** Agentic Tool-Calling, Hybrid Retrieval (Dense + Sparse/Lexical), Cross-Encoder Reranking, RRF, AST/Tree-Sitter Chunking, Prompt Caching, Guardrails & Critic Verification, MRR / Recall@k & Black-Box Eval Harnesses
- **Backend & Data:** Java, Spring Boot, Reactor Netty (WebClient SSE), Python, FastAPI, Qdrant, MySQL, Oracle SQL / PL/SQL, Redis
- **Testing & Ops:** JUnit / Mockito (Adversarial Multi-Tenant & RBAC Suites), Pytest, Ruff, Mypy, Docker, GitHub Actions (CI/CD)
