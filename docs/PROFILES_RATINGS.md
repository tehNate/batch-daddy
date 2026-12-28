# BatchDaddy Profiles, Ratings & Job Types (tracker 0.7.0)

## Job-type taxonomy

`GET /api/market/categories` returns the canonical categories plus automation modes. Jobs, projects and
BatchPlans carry `category` (validated slug) and `automation_mode` (`one_shot`, `standing`, `scheduled`,
`crawler`). Aliases (labels, common names) are accepted and normalized.

| Slug | Label | Default job type |
|---|---|---|
| `ocr` | OCR | `DOC_OCR_ANALYZE` |
| `research` | Research | `LLM_GENERATE` |
| `data_compilation` | Data Compilation | `LLM_GENERATE` |
| `crawling` | Crawling | `LLM_GENERATE` (crawler workers capability `http_fetch` planned) |
| `data_extraction` | Data Extraction | `LLM_GENERATE` |
| `summarization` | Summarization | `LLM_GENERATE` |
| `classification` | Classification | `LLM_GENERATE` |
| `translation` | Translation | `LLM_GENERATE` |
| `model_evaluation` | Model Evaluation | `LLM_GENERATE` |
| `model_training` | Model Training | `LLM_GENERATE` (future `TRAIN_LORA`) |
| `general_inference` | General Inference | `LLM_GENERATE` |
| `compute_benchmark` | Compute Benchmark | `MATMUL_I32` / `INFERENCE` |

- `POST /api/jobs` accepts `category`, `automation_mode`; projects inherit them from the BatchPlan
  (`category` inferred as `ocr` for DOC stages else `general_inference`; `automation_mode` defaults to
  `standing` when the plan uses feed/upstream stages, else `one_shot`). `POST /api/projects/{id}/publish`
  validates/resolves `category` and `automation_mode`; `GET /api/market/projects?category=ocr` filters.
- BatchPlan v1 planner prompt now includes `category` and `automation_mode`.

## Profiles (linked to CoCo login)

Profiles are keyed by CoCo `account_id` (Chat SSO / account token / `account_token` on worker register).
Workers registered with `account_token` (or linked by payout address) roll their tasks/rewards up to the
account.

| Method | Path | Auth | Purpose |
|---|---|---|---|
| GET | `/profile` · `/profile/{handle}` | web page | Profile page (own editor when signed in via `/chat`) |
| GET | `/api/profile/me` | account | Auto-create + return own profile (workers, earnings, linked devices) |
| PUT | `/api/profile` | account | `{handle?, display_name?, bio?, avatar_color?, visibility?, show_earnings?, open_to_invites?}` |
| GET | `/api/profiles/{handle}` | optional | Public view (private → 404 unless owner) |
| POST | `/api/ratings` | project/job owner (account/company/admin) | Rate a contributor after completed work |
| GET | `/api/market/leaderboard?category=&limit=` | public | Top public profiles by rating (category or overall) |

Public profile shows: overall rating/tier, verified task stats, **specialties per job type**, **model
expertise** (per `model_id + sha256`, custom models flagged), recent reviews, projects joined, models
published, optional earnings. Private/unlisted profiles are excluded from leaderboards.

## Ratings

- Automatic signals: completed tasks, verified results, success/reliability `(done+1)/(done+failed+2)`,
  verified rate, compute time; chat turns are excluded.
- Owner reviews: **1–5 stars** + optional tags/comment, once per `(rater, project/job, worker)`. The
  worker must have a completed task there and be linked to an account; owners cannot rate themselves.
- Smoothed score: reviews `(4.0×3 + Σscores)/(3+n)`; blended `rating = 0.7×review + 0.3×(5×reliability)`
  when reviews exist, otherwise `5×reliability` (auto). Tiers: `expert` (≥25 tasks, ≥3 reviews, ≥4.6),
  `skilled` (≥5 tasks, ≥1 review, ≥4.2), `rising`, `new`.
- `work_ratings` stores category/model snapshot from the rated task so custom-model specialties are
  measured separately from stock Qwen.

## Tests

`tests/test_profiles.py`: taxonomy (12 categories/4 automation modes), plan category/automation
persistence, publish alias validation, login-linked profile rollup, handle validation/uniqueness,
public/private visibility, owner rating workflow/permissions/duplicates/self-rating block, leaderboard.
