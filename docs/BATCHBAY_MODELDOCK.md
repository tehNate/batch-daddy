# BatchBay + ModelDock (tracker 0.6.0)

BatchBay is the project/pool marketplace plus the worker cart/queue. ModelDock is the model registry and
direct-download distribution (own SQLite DB + 110 disk, no external host / GitHub / BitTorrent, no payments).

## Private projects + invite codes

Every project has `visibility` (`private` default, `public`, `pool`) and `join_policy`
(`invite` for private; `open` or `approval` for public/pool). Private projects are **unlisted** —
they are reachable only through invite codes (or by their owning team).

Team auto-access: the owning account's linked workers and the owning company's pool workers are always
active members. Everyone else needs a code, an open join, or owner approval.

Owner endpoints (account/company token or admin):

| Method | Path | Purpose |
|---|---|---|
| POST | `/api/projects/{id}/publish` | `{visibility, join_policy, pool_slug?, category?, tags?, max_workers?}` — publish/update |
| POST | `/api/projects/{id}/unpublish` | back to unlisted private |
| POST | `/api/projects/{id}/invites` | `{label?, max_uses? (0=unlimited), expires_in_s? (60..90d)}` → returns code `BD-XXXX-XXXX` **once** |
| GET | `/api/projects/{id}/invites` | metadata only (uses, max, expiry, revoked; never the code/hash) |
| DELETE | `/api/projects/{id}/invites/{invite_id}` | revoke |
| GET | `/api/projects/{id}/members` | members list |
| POST | `/api/projects/{id}/members/{worker_id}` | `{action: approve|reject|remove}` |

Worker endpoints (`X-Worker-Id` + `X-Worker-Token`; or `worker_id`+`token` in body):

| Method | Path | Purpose |
|---|---|---|
| POST | `/api/market/invites/redeem` | `{code}` → join project via invite; auto-adds to cart unless `add_to_queue:false` |
| POST | `/api/market/projects/{id}/join` | `{invite_code?}` — private/invite needs code; pool needs company membership; approval → pending |
| DELETE | `/api/market/projects/{id}/join` | leave (team projects cannot be left) |
| GET | `/api/worker/queue` | cart/queue + pending join requests |
| POST | `/api/worker/queue` | `{project_id, invite_code?}` — auto-joins if allowed; 202 if approval pending |
| DELETE | `/api/worker/queue/{project_id}` | remove from cart |
| PUT | `/api/worker/queue` | `{project_ids:[...]}` reorder |

Marketplace (public; worker auth adds pool visibility/membership state):

- `GET /api/market/projects?q=&pool=&visibility=&category=&mine=1` — published public/pool projects
  (never private); `mine=1` lists owned/joined/pending/team projects.
- `GET /api/market/projects/{id}` — detail; private returns 404 unless owner/team/member.
- `GET /api/market/pools` — active company pools with worker/project counts.
- `GET /explore` — web page listing public projects, pools and public ModelDock models.

Task gating: project jobs (`jobs.project_id != ''`) are claimable only by active project members,
the owning account's linked workers, or the owning company's pool workers. `next_task` prefers
projects earlier in the worker's cart/queue (`ORDER BY queue position, priority`).

## ModelDock (models on 110 disk + SQLite)

- Own SQLite DB `BATCH_MODELDOCK_DB` (default `<tracker db dir>/modeldock.db`), blob dir
  `BATCH_MODELDOCK_DIR` (default `/opt/batchdaddy/models`). `BATCH_MODELDOCK_CHUNK_SIZE` default 4 MiB
  (max 8 MiB, stays under the 204 nginx 10 MB body limit).
- Visibility: `public` (anyone), `pool` (members of `company_slug` company pool + company token + owner/admin),
  `private` (owner account/company, owner account's linked worker, admin).
- No encryption yet — manifest has `"encryption": null` reserved; see BATCHDADDY_TODO.md.
- Files must be `.gguf`; verified on completion: exact chunk sizes, assembled size, SHA-256, `GGUF` magic.
  Stored deduplicated at `<storage>/<sha256>/<name>`.

| Method | Path | Auth | Purpose |
|---|---|---|---|
| GET | `/api/modeldock/config` | public | chunk size, max bytes, roles, visibilities |
| GET | `/api/modeldock/models?q=&company_slug=&visibility=` | optional worker/account/company | accessible catalog |
| GET | `/api/modeldock/models/{model_id}` | optional | detail + versions + manifest |
| POST | `/api/modeldock/versions` | account/company/admin | `{model_id?, name, version, description?, license?, base_model?, tags?, visibility, files:[{name, role, size, sha256}]}` → `uploads[]` |
| GET | `/api/modeldock/uploads/{upload_id}` | upload owner | received chunk indices |
| PUT/POST | `/api/modeldock/uploads/{upload_id}/chunks/{index}` | upload owner | raw chunk body (exact length) |
| POST | `/api/modeldock/uploads/{upload_id}/complete` | upload owner | assemble + verify (size, SHA-256, GGUF) |
| POST | `/api/modeldock/versions/{version_id}/publish` | owner | build manifest v2, activate |
| GET | `/api/modeldock/files/{file_id}` | per visibility | direct download (FileResponse, supports Range) |

Desktop `batchdaddy-cli --publish-model <file.gguf>` implements the chunked upload + publish flow;
apps browse/download accessible models.
