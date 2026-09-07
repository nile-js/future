---
name: documentation-curator
description: >
  Curates focused, implementation-ready documentation from any external source — official docs,
  API references, blogs, GitHub repos, or regular websites. Fetches content using multiple tools,
  distills it into structured internal reference guides that enable agents to integrate any provider,
  API, SDK, or service without reading original sources.
  Use when: "create docs for [provider]", "document [API/service]", "curate [integration] docs",
  "build reference for [SDK/library]", "document [website/page]", or any task requiring
  structured documentation from external sources.
---

# Documentation Curator

Transforms external documentation — official docs, API references, blogs, wikis, GitHub READMEs,
or any website — into focused, implementation-ready internal references.

## When to Use

- Integrating a new provider, API, or service into a project
- Documenting a library/framework for team reference
- Creating onboarding docs for complex external systems
- Building integration guides from scattered documentation
- Curating knowledge from blogs, tutorials, or forum posts

## Tool Setup

Three tools for fetching content. Install what you need:

| Tool | Installation | Purpose |
|------|--------------|---------|
| `webfetch` | Built-in | Quick single-page fetches |
| `agent-browser` | `pnpm add -g agent-browser && agent-browser install` | JS-rendered sites, SPAs |
| `crawl4ai` | See [crawl4ai setup](#method-2-crawl4ai-for-regular-websites-blogs-tutorials) | Blogs, tutorials, multi-page crawls |

Run `agent-browser -h` after install to see all commands.

## Content Fetching Strategy

Not all documentation sources are equal. Use the right tool for the job.

### Tool Selection

| Source Type | Primary Tool | Fallback |
|-------------|--------------|----------|
| Proper docs site (OpenAPI, GitBook, Docusaurus, etc.) | `webfetch` (built-in tool) | `crawl4ai` |
| llms.txt available | `webfetch` + append `/llms.txt` | `crawl4ai` |
| Regular website (blog, tutorial, forum) | `crawl4ai` | `webfetch` |
| GitHub repo / README | `webfetch` (raw URL) | `crawl4ai` |
| SPA / JS-rendered content | `agent-browser` (renders JS) | `crawl4ai` |
| Single page, quick grab | `webfetch` | `crawl4ai` |

**Note:** `webfetch` is a built-in tool in opencode — use it directly, no installation needed.

### Method 1: agent-browser (For interactive/JS-rendered sites)

agent-browser is a browser automation CLI that renders JavaScript and can extract content from SPAs.

**Install (one-time):**

```bash
# Preferred: pnpm
pnpm add -g agent-browser

# Alternative: npm
npm install -g agent-browser

# First time only: download Chrome
agent-browser install
```

**Quick check:** Run `agent-browser -h` to see all commands.

**Key commands for documentation:**

```bash
# Open a page and get its accessibility tree (snapshot)
agent-browser open https://docs.example.com/api/reference
agent-browser snapshot -i                   # interactive elements only
agent-browser snapshot -i -c               # compact mode
agent-browser snapshot -i -d 3             # limit depth

# Get text content of specific elements
agent-browser get text @e1                 # get text from ref
agent-browser get title                    # page title
agent-browser get url                      # current URL

# Extract all text from page
agent-browser open https://docs.example.com/api
agent-browser snapshot -i --json           # machine-readable output
```

**When to use agent-browser:**
- SPAs with heavy JavaScript rendering (React, Vue, Angular docs)
- Sites that block simple fetchers but allows headless browsers
- Need to interact with page (click expand, navigate tabs)
- For static docs sites, prefer `webfetch` (faster)

**Tip:** Run `agent-browser -h` to see full command reference and flags.

### Method 2: crawl4ai (For regular websites, blogs, tutorials)

crawl4ai handles JS-rendered content, SPAs, and regular websites that aren't proper doc sites.

**Setup (one-time):**

```bash
# Create venv in project root (preferred)
uv venv .crawl4ai-venv
source .crawl4ai-venv/bin/activate
uv pip install crawl4ai
crawl4ai-setup
crawl4ai-doctor

# If browser issues occur:
python -m playwright install chromium
```

**Before using crawl4ai, always activate the venv:**

```bash
source .crawl4ai-venv/bin/activate
```

**CLI usage:**

```bash
# Basic crawl → markdown output
crwl https://blog.example.com/integration-guide -o markdown

# Deep crawl with BFS, multiple pages
crwl https://docs.example.com --deep-crawl bfs --max-pages 10

# Extract specific content with LLM
crwl https://example.com/products -q "Extract API endpoints and their parameters"
```

**Python usage (for complex extraction):**

```python
import asyncio
from crawl4ai import *

async def main():
    async with AsyncWebCrawler() as crawler:
        result = await crawler.arun(
            url="https://docs.example.com/api",
        )
        print(result.markdown)

asyncio.run(main())
```

**When to use crawl4ai over agent-browser:**
- Content is behind JS rendering (React/Vue/Angular docs)
- Need to crawl multiple linked pages systematically
- Website blocks simple fetchers but allows headless browsers
- Want LLM-powered extraction of specific information

### Method 3: webfetch (Built-in tool, quick and simple)

No installation needed — `webfetch` is a built-in opencode tool.

**Usage:**
```
# Direct URL fetch (markdown by default)
webfetch https://docs.example.com/api

# For raw GitHub content
webfetch https://raw.githubusercontent.com/org/repo/main/README.md
```

**When to use webfetch:**
- Quick single-page grabs
- Static content sites
- GitHub READMEs and markdown files
- As fallback when other tools fail

### Multi-URL Fetching Pattern

When given multiple URLs (common for provider docs), batch them:

```
Phase 1: Fetch all URLs in parallel using webfetch/agent-browser
Phase 2: Identify gaps (missing topics, broken links)
Phase 3: Deep-dive into specific pages with agent-browser --filter or crawl4ai
Phase 4: Cross-reference between pages for completeness
```

## Workflow

### Phase 1: Understand the Task

Before fetching anything:

1. **What is being documented?** Provider, API, SDK, service name
2. **What URLs are provided?** List all source URLs
3. **What does the project already have?** Check existing integrations for patterns
4. **What aspects matter?** Auth, operations, errors, formats, testing
5. **Where will docs go?** Output directory (usually `docs/internal/{name}/`)

```bash
# Check existing integrations for reference patterns
ls packages/backend/src/integrations/ 2>/dev/null
ls src/providers/ 2>/dev/null
find . -name "provider.ts" -o -name "types.ts" | head -20
```

### Phase 2: Fetch Content

Gather documentation from all provided URLs using appropriate tools.

**Priority order:**
1. API reference (endpoints, request/response schemas)
2. Getting started / authentication guides
3. Provider-specific details (limits, supported entities)
4. Error codes and failure handling
5. Testing/sandbox information
6. SDKs, examples, tutorials

**Tips:**
- If URL returns HTML, try appending `.md` or check for `llms.txt`
- Walk ancestor paths toward `/` to find nearest docs index
- For large doc sites, fetch the index first, then specific pages
- Use `--filter` to focus on relevant sections
- For SPAs, use agent-browser (renders JS) or crawl4ai

### Phase 3: Analyze Existing Codebase

Read existing integrations to understand the project's integration pattern:

```bash
# Find provider implementations
find packages/backend/src/integrations -name "provider.ts" -o -name "types.ts"

# Find integration contracts/types
grep -r "ProviderProtocol\|PaymentProvider\|IntegrationContract" packages/

# Read one complete implementation for reference
cat packages/backend/src/integrations/payments/providers/pivot/provider.ts
```

**Key things to extract:**
- Provider protocol/interface definition
- How auth is handled (tokens, OAuth, API keys)
- What operations are supported
- Response envelope format
- Status code mappings
- Error handling patterns

### Phase 4: Structure

Create docs in `docs/internal/{provider-name}/` (or project's doc convention):

```
docs/internal/{name}/
├── README.md              # Overview, quick reference, endpoints
├── authentication.md      # Auth mechanism, tokens, signatures
├── {operation-1}.md       # e.g., deposits.md, create-order.md
├── {operation-2}.md       # e.g., payouts.md, webhooks.md
├── {operation-3}.md       # e.g., refunds.md
├── entities.md            # Supported entities/countries/currencies (if applicable)
├── toolkit.md             # Helper endpoints, configuration
├── failure-codes.md       # Error codes, status mappings
└── testing.md             # Sandbox/test information
```

### Phase 5: Write

For each file, follow the templates below. Be thorough — the goal is that an implementor never needs to read the original docs.

## Document Templates

### README.md Template

```markdown
# {Provider/Service} Integration Guide

## Overview

{One paragraph: what it does, API type, key characteristics}

**Key Characteristics:**
- **API Type:** REST/GraphQL/gRPC, JSON/XML, sync/async
- **Auth:** {auth method}
- **Idempotency:** {how it works}
- **Supported Operations:** {list}

## Environments

| Environment | Base URL | Dashboard |
|-------------|----------|-----------|
| Sandbox | {url} | {url} |
| Production | {url} | {url} |

## Authentication

{Brief auth summary, link to authentication.md}

## Core API Flow

```
{High-level flow diagram}
```

## Endpoints Quick Reference

| Operation | Method | Path |
|-----------|--------|------|
| {Op 1} | {METHOD} | `{path}` |
| {Op 2} | {METHOD} | `{path}` |

## Status Codes

### Initiation Statuses
| Status | Description | Callback? |
|--------|-------------|-----------|
| `{STATUS}` | {description} | Yes/No |

### Processing Statuses
| Status | Description | Final? |
|--------|-------------|--------|
| `{STATUS}` | {description} | Yes/No |

## Important Implementation Notes

1. {Critical note 1}
2. {Critical note 2}
3. {Critical note 3}

## Documentation Files

- [{file}.md](./{file}.md) - {description}

## Official Documentation

- {Link 1}
- {Link 2}
```

### Operation Endpoint Template

```markdown
# {Provider} {Operation} Guide

{One paragraph: what this operation does}

## Initiate {Operation}

**Endpoint:** `{METHOD} {path}`

### Request Body

\`\`\`typescript
{
  field: type;    // Description, REQUIRED/optional
}
\`\`\`

### Response (200)

\`\`\`typescript
{
  field: type;    // Description
}
\`\`\`

### Example

\`\`\`json
{request}
\`\`\`

**Response:**
\`\`\`json
{response}
\`\`\`

## Check {Operation} Status

**Endpoint:** `{METHOD} {path}`

### Response

\`\`\`typescript
{response type}
\`\`\`

## {Operation} Callback

{How callbacks work, what they contain}

## Flow Diagram

```
{ASCII flow diagram}
```

## Initiation Failure Codes

| Code | Description |
|------|-------------|
| `{CODE}` | {description} |

## Transaction Failure Codes

| Code | Description |
|------|-------------|
| `{CODE}` | {description} |

## Implementation Tips

1. {Tip 1}
2. {Tip 2}
3. {Tip 3}
```

### Authentication Template

```markdown
# {Provider} Authentication

## {Auth Method}

{Detailed auth explanation}

### Setup Steps

1. {Step 1}
2. {Step 2}

### Request Format

\`\`\`http
{example headers}
\`\`\`

### Token Management

- {Token lifecycle}
- {Refresh mechanism}
- {Expiration handling}

## Error Codes

| Code | HTTP | Description |
|------|------|-------------|
| `{CODE}` | {status} | {description} |

## Implementation Notes

- {Note 1}
- {Note 2}
```

### Failure Codes Template

```markdown
# {Provider} Failure Codes Reference

## Technical Failure Codes

These indicate integration issues.

| Code | HTTP | Operation | Description |
|------|------|-----------|-------------|
| `{CODE}` | {status} | {ops} | {description} |

## Transaction Failure Codes

These occur during live operation.

| Code | Description |
|------|-------------|
| `{CODE}` | {description} |

## Status Mapping

Map provider statuses to internal statuses:

| Provider Status | Internal Status |
|-----------------|-----------------|
| `{STATUS}` | `{internal}` |
```

### Testing Template

```markdown
# {Provider} Sandbox Testing

## Overview

{Sandbox differences from production}

## Test Credentials

| Item | Value |
|------|-------|
| API Key | `{key}` |
| Base URL | `{url}` |

## Test Data

### {Entity} Test Cases

| Input | Expected Outcome | Notes |
|-------|------------------|-------|
| {input} | {outcome} | {notes} |

## Testing Patterns

### Successful {Operation}

\`\`\`json
{example request}
\`\`\`

### Failed {Operation}

\`\`\`json
{example request}
\`\`\`

## Notes

- {Important test note 1}
- {Important test note 2}
```

## Quality Checklist

Before finishing, verify:

- [ ] **All URLs from user are covered** - Every requested source has content
- [ ] **Auth is clear** - Implementor knows exactly how to authenticate
- [ ] **Request/response shapes are complete** - No guessing at field types or required fields
- [ ] **Status codes mapped** - Provider statuses mapped to internal statuses
- [ ] **Failure codes documented** - All known error codes with descriptions
- [ ] **Test data included** - Sandbox numbers, test credentials, example requests
- [ ] **Implementation tips** - Practical advice beyond just API specs
- [ ] **Consistent format** - All files follow the same structure
- [ ] **No lazy documentation** - Every detail needed for implementation is present

## Tips for Quality Output

1. **Be thorough on schemas** - Complete TypeScript types, not abbreviated
2. **Include real examples** - Copy-pasteable request/response pairs
3. **Map to internal types** - Show how provider maps to your system
4. **Document edge cases** - Idempotency, duplicates, timeouts
5. **Add context** - Why things work a certain way, not just what
6. **Cross-reference** - Link between docs for related concepts
7. **Test data is gold** - Real sandbox numbers save hours of debugging
8. **Don't skip "boring" pages** - Error codes, limits, rate limits matter

## Example Usage

**User:** "Create docs for Stripe payments using these URLs: https://stripe.com/docs/api, https://stripe.com/docs/webhooks"

**Agent workflow:**
1. Check existing payment integrations for pattern
2. Fetch: `agent-browser read https://stripe.com/docs/api --llms index`
3. Fetch key pages with `agent-browser read --filter` or `webfetch`
4. Create `docs/internal/stripe/` with complete reference
5. Map Stripe statuses to internal payment statuses
6. Include test card numbers and webhook examples

**User:** "Document the Shopify API from https://shopify.dev/docs/rest"

**Agent workflow:**
1. Fetch index: `agent-browser read https://shopify.dev/docs/rest --llms index`
2. Deep crawl if needed: `crwl https://shopify.dev/docs/rest --deep-crawl bfs --max-pages 20`
3. Focus on auth, products, orders, webhooks
4. Create structured docs with complete type definitions

**User:** "Curate this blog post about integrating with Plaid: https://blog.plaid.com/integration-guide"

**Agent workflow:**
1. Use `crawl4ai` or `webfetch` for blog content
2. Extract API details, code examples, gotchas
3. Create `docs/internal/plaid/` with integration reference
4. Note any discrepancies with official docs
