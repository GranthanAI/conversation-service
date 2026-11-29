# Quick wins: finish and verify (29 Nov 2026)

Everything below ran through the gateway (`http://localhost:8080/api/v1`) with real gateway tokens. No check failed, so no feature code was changed. Not pushed.

## V1 Kafka topic
- `billing-service/scripts/topics.txt` now lists `chat.response.suggestions | llm-service -> conversation-service (follow-up questions)`; `topics.sh` reads that file and creates every listed topic.
- On the broker (`graphgpt-kafka`), `chat.response.generated` has 3 partitions, replication 1. `chat.response.suggestions` already existed with the same layout (conversation-service had subscribed first, so the broker created it), so `--if-not-exists` did nothing.
- `kafka-consumer-groups.sh --describe` for `conversation-service.chat-events.v1`: all 3 partitions of `chat.response.suggestions` are assigned, lag 0.

## V2 Services on HEAD
No service exposes `/info` or a version, so each row compares the repo HEAD with the process start time after the restart.

| Service | Port | Health | HEAD | Process started (IST, 29 Nov) |
| --- | --- | --- | --- | --- |
| graph-service | 8000 | `/` 200 | eb01615 | 13:31 |
| billing-service api / worker | 8090 / 9100 | `/readyz` 200, `/healthz` 200 / `/metrics` 200 | c710de3 | 13:32 / 13:32 |
| api-gateway | 8080 | `/api/v1/auth/health`, `/billing/health`, `/conversations/health` 200 | 59e19cc at 13:32; restarted again at 14:05 on the new rate-limit commit | 14:05 |
| conversation-service | 8002 | `/v1/health/live` 200 | c1a0d9f | 13:32 |
| llm-service | 8003 | `/ready` 200 | f69e348 | 13:32 |

## V3 End to end
Users (registered through `/auth/register`; the email-verified flag was set directly in the auth database because dev has no mailbox): Free `e2e-free-1129@example.com`, Pro `e2e-pro-1129@example.com` (billing admin override), staff `e2e-staff-1129@example.com` (`grant-role admin`).
Real model calls: about 30 including follow-up and helper calls. Every request and response is in `log.jsonl` in the e2e temp folder on this machine.

| # | Check | Result | Evidence |
| --- | --- | --- | --- |
| 1a | Edit case 1 (second question) | PASS | 202; new branch parent = A, branch point = A's first answer; `GET .../context` lineage `upto_message_id` is that answer; `edited_from_message_id` is the edited question |
| 1b | Edit case 2 (first question of a branch) | PASS | 202; sibling: same parent (A) and same `branch_message_id` as branch B |
| 1c | Edit case 3 (first question of a root) | PASS | 202; new root (`parent_conversation_id` null) |
| 1d | `GET .../edits` | PASS | each lists exactly its new branch |
| 2 | Thumbs down and admin list | PASS | PUT 200 `{rating: down, reason: too_long}`; history shows it; `/feedback/admin` as admin 200 with excerpts, model and group and no user id or email; Pro user 403 `Forbidden: staff only`; another user's PUT 403 |
| 3a | Share hierarchy, public read | PASS | 201, token of 43 characters, shown once; public read without a token 200 with 4 conversations, `Cache-Control: private, max-age=60`, `X-Robots-Tag: noindex`; no real conversation, user or file ids, no `@` |
| 3b | Revoke, then read | PASS | DELETE 204; the same read 404 `share_not_found` |
| 3c | 61 fast reads from one IP | PASS | 57 x 404 then 429 with `Retry-After` (the minute's counter already held earlier reads) |
| 4a | Temporary chat not listed | PASS | created with `temporary: true`, `expires_at` +24 h; absent from `GET /conversations` |
| 4b | No memory facts | PASS (weak) | `GET /memory/facts` 0 before and 0 after two messages that stated a name, city and subject. No normal-chat control was run, so this does not prove memory would have stored them |
| 4c | Not in the graph | PASS | `GET /graph/conversations/<id>` 404; a normal conversation returns 200 |
| 4d | Expiry | PASS | `expires_at` moved into the past in `temporary_conversations`; the running worker's next sweep logged `temporary_conversations_expired`; the conversation now returns 404 (soft delete, then the cleanup worker purged it); `conversation.deleted` for its id is on the topic |
| 5a | Follow-ups | PASS | 1,814-char answer; 3 suggestions on the assistant row after 3.0 s; `chat.response.suggestions` published; `usage.metered` with `feature: followups` (gemini-3.1-flash-lite, 609 in / 52 out) |
| 5b | Preference off | PASS | `PATCH /preferences {suggest_followups: false}`; a 1,878-char answer got no suggestions and no new metered event (preference restored afterwards) |
| 6a | Think on gpt-oss | PASS | `gpt-oss-120b` and `gpt-oss-20b`: answer arrived, assistant row `think: true`, final SSE event `think: true`, billing usage shows 152-514 output tokens for a one-sentence answer (reasoning counted) |
| 6b | Think on Gemini | PASS for `gemini-3.5-flash-lite` and `gemini-3.1-flash-lite` (think true; 302 output tokens for a short answer). NOT RUN for `gemini-3.8-flash`: Google returned `503 UNAVAILABLE "This model is currently experiencing high demand"` twice (not a parameter rejection), so the chain fell back to gpt-oss |
| 6c | Think on Claude and GPT-6 | NOT RUN | llm-service has no Anthropic or OpenAI credentials (`GET /billing/me/models` shows `available: false` for claude-haiku/sonnet and gpt-6-luna/sol), so no reasoning parameter was ever sent to them |
| 6d | No thinking text in the stream | PASS as far as observable | streamed chunks never contained more than the final answer and no reasoning markers. The SSE capture was itself incomplete in think and non-think calls (a replay returned only the first chunk before the final event), so this is not a proof of equality |
| 6e | Daily limit | PASS | after 10 think requests the 11th returned 403 `plan_limit`, `limit: think_longer_per_day`; `usage_today.total` was 22 before and 22 after (nothing reserved) |
| 7 | Groq `think_effort_fallback` | 0 | no such line in `.logs/llm.log` |

## Findings
1. **A leftover published catalog overrides `plans.yaml` whenever billing starts or syncs.** The dev database still holds the draft `e2e-down-1795272514`. After the restart it created `pro` v9 with `think_longer_per_day: 0`, so the Pro user had no think allowance until `catalog sync --yaml` was run again (pro v10) and the override re-granted (an override pins the plan version it was created on). Do not restart billing again without re-running the sync, or retire that draft.
2. Several `gpt-oss-20b` think requests were answered by `gemini-3.1-flash-lite` (the Groq model failed first and the chain fell back). One `gpt-oss-20b` think answer used 4,096 output tokens for a trivial question (reasoning ran to the cap).
3. Dev users need their email-verified flag set in the auth database (no mail in dev).

## Manual checklist for the owner (not checkable here)
- Dictation: the mic shows only in Chrome or Edge; first use shows the tooltip; Hindi (hi-IN) text lands at the cursor; blocked-mic and offline messages; stops on send and on navigation.
- Read aloud: speaker on a sent answer; code, diagram and table are announced, not read; one reading at a time; speed and voice settings in Settings > AI preferences.
- Frontend in a real browser: thumbs and the reason dialog, edit pencil and "Edited · N versions", share dialog and `/s/<token>` in a private window, temporary toggle, banner and leave prompt, follow-up chips, think toggle states.

## 29 Nov re-checks
Real model calls: 6 (Gemini and gpt-oss/Groq only), through the gateway, as the Pro test user.

| Check | Result | Evidence |
| --- | --- | --- |
| Think on `gemini-3.8-flash` | NOT RUN | The 503 "high demand" came back (llm log: `Gemini generation failed`, then the circuit breaker for `gemini:gemini-3.8-flash` opened after 3 failures). The first try was answered by `openai/gpt-oss-120b` with `think: true`, so that does not count for 3.8. A second try later got 409 `model_not_in_plan` ("isn't available right now"), because billing hides a model whose breaker is open. Not a failure of the think parameter. Retry after the breaker closes |
| Temporary chat memory, with control | PASS | Normal chat with a name, city and subject: `GET /memory/facts` went 0 to 1 within 60 s (one fact stating all three). `DELETE /memory/facts` (200) brought it to 0. The same message in a temporary chat: still 0 after 60 s |

Side effect: the Pro test user's `think_longer_per_day` counter for today had reached 10 in the earlier e2e, so I set that one row in `think_usage_daily` back to 0 to allow the re-check.
