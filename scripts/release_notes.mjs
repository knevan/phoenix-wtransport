#!/usr/bin/env node
// Generates grouped Markdown release notes from native `git log` (SHA-1 and SHA-256
// compatible — avoids libgit2's SHA-256 limitation in git-cliff) following the
// grouping and formatting rules defined in `cliff.toml`.
//
// Usage:
//   node scripts/release_notes.mjs [--tag v0.2.0] [--output release_notes.md]

import { execFileSync } from "node:child_process"
import { writeFileSync } from "node:fs"

const GROUPS = [
  { id: 0, title: "Breaking Changes" },
  { id: 1, title: "Features" },
  { id: 2, title: "Optimization" },
  { id: 3, title: "Bug Fixes" },
  { id: 4, title: "Refactor" },
  { id: 5, title: "Documentation" },
  { id: 6, title: "Testing" },
  { id: 7, title: "CI & Maintenance" },
]

const SKIP_PATTERNS = [
  /^chore\(release\):/i,
  /^chore:\s*bump version/i,
  /^[0-9]+\.[0-9]+\.[0-9]+ release/i,
  /^Merge pull request #/,
  /^Merge branch /,
]

const GROUP_PATTERNS = [
  { re: /^feat(?:\([^)]+\))?!?:/i, group: 1 },
  { re: /^perf(?:\([^)]+\))?!?:/i, group: 2 },
  { re: /^fix(?:\([^)]+\))?!?:/i, group: 3 },
  { re: /^refactor(?:\([^)]+\))?!?:/i, group: 4 },
  { re: /^docs?(?:\([^)]+\))?!?:/i, group: 5 },
  { re: /^test(?:\([^)]+\))?!?:/i, group: 6 },
  { re: /^(?:ci|chore|build|style|deps)(?:\([^)]+\))?!?:/i, group: 7 },
]

const CONVENTIONAL_RE = /^([a-z]+)(?:\(([^)]+)\))?(!)?:\s*(.+)$/i
const BREAKING_BODY_RE = /(?:^|\n)BREAKING[ -]CHANGE:/i
const PR_SUFFIX_RE = /\s*\(#(\d+)\)$/
const NOREPLY_EMAIL_RE = /^(?:\d+\+)?([^@]+)@users\.noreply\.github\.com$/i

function git(args) {
  return execFileSync("git", args, { encoding: "utf8" }).trim()
}

function parseArgs(argv) {
  const opts = { tag: process.env.GITHUB_REF_NAME || null, output: null }
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === "--tag" && argv[i + 1]) {
      opts.tag = argv[++i]
    } else if (argv[i] === "--output" && argv[i + 1]) {
      opts.output = argv[++i]
    }
  }
  return opts
}

function detectRepo() {
  if (process.env.GITHUB_REPOSITORY) {
    return process.env.GITHUB_REPOSITORY
  }
  try {
    const remote = git(["remote", "get-url", "origin"])
    const match = remote.match(/github\.com[:/]([^/]+\/[^/.]+?)(?:\.git)?$/)
    if (match) return match[1]
  } catch {
    // Fall through to default
  }
  return "knevan/phoenix-wtransport"
}

function detectTags(explicitTag) {
  const currentTag =
    explicitTag ||
    (() => {
      try {
        return git(["describe", "--tags", "--exact-match", "--match", "v[0-9]*"])
      } catch {
        return "HEAD"
      }
    })()

  const merged = git([
    "tag",
    "--merged",
    currentTag,
    "--list",
    "v[0-9]*",
    "--sort=-v:refname",
  ])
    .split(/\r?\n/)
    .map((t) => t.trim())
    .filter(Boolean)

  const prevTag = merged.find((t) => t !== currentTag) || null
  return { currentTag, prevTag }
}

function readCommits(prevTag, currentTag) {
  const range = prevTag ? `${prevTag}..${currentTag}` : currentTag
  const SEP_FIELD = "\x1f"
  const SEP_REC = "\x1e"
  const format = ["%H", "%an", "%ae", "%s", "%b"].join(SEP_FIELD) + SEP_REC

  const raw = git(["log", "--reverse", `--format=${format}`, range])
  if (!raw) return []

  return raw
    .split(SEP_REC)
    .map((rec) => rec.trim())
    .filter(Boolean)
    .map((rec) => {
      const [sha, authorName, authorEmail, subject, body = ""] = rec.split(SEP_FIELD)
      return { sha, authorName, authorEmail, subject: subject || "", body }
    })
}

async function fetchGitHubUsernames(repo, prevTag, currentTag, commits) {
  const token = process.env.GITHUB_TOKEN
  const map = new Map()
  if (!token || commits.length === 0) return map

  const headers = {
    Accept: "application/vnd.github+json",
    Authorization: `Bearer ${token}`,
    "User-Agent": "phoenix-wtransport-release-notes",
    "X-GitHub-Api-Version": "2022-11-28",
  }

  // Fast path: one compare API request resolves all commit authors at once
  // (or list commits on currentTag when there is no previous tag yet).
  const url =
    prevTag && currentTag !== "HEAD"
      ? `https://api.github.com/repos/${repo}/compare/${encodeURIComponent(prevTag)}...${encodeURIComponent(currentTag)}`
      : `https://api.github.com/repos/${repo}/commits?sha=${encodeURIComponent(currentTag)}&per_page=100`

  try {
    const resp = await fetch(url, { headers })
    if (resp.ok) {
      const data = await resp.json()
      const items = Array.isArray(data) ? data : data.commits || []
      for (const item of items) {
        const login = item.author?.login || item.committer?.login
        if (item.sha && login) map.set(item.sha, login)
      }
    }
  } catch {
    // Fall back to noreply email / git author name if API call fails.
  }

  return map
}

function upperFirst(str) {
  if (!str) return ""
  return str.charAt(0).toUpperCase() + str.slice(1)
}

function classifyCommit(commit) {
  const { subject, body } = commit
  const isBreaking =
    /^[a-z]+(?:\([^)]+\))?!:/i.test(subject) || BREAKING_BODY_RE.test(body)

  if (!isBreaking && SKIP_PATTERNS.some((re) => re.test(subject))) {
    return null
  }

  let prNumber = null
  let cleanSubject = subject
  const prMatch = cleanSubject.match(PR_SUFFIX_RE)
  if (prMatch) {
    prNumber = prMatch[1]
    cleanSubject = cleanSubject.replace(PR_SUFFIX_RE, "")
  }

  let scope = null
  let title = cleanSubject
  const convMatch = cleanSubject.match(CONVENTIONAL_RE)
  if (convMatch) {
    scope = convMatch[2] || null
    title = convMatch[4]
  }

  let group = 7
  if (isBreaking) {
    group = 0
  } else {
    const matched = GROUP_PATTERNS.find(({ re }) => re.test(subject))
    if (matched) group = matched.group
  }

  return {
    ...commit,
    group,
    scope,
    title: upperFirst(title.trim()),
    prNumber,
  }
}

function resolveAuthor(commit, githubLogins) {
  const apiLogin = githubLogins.get(commit.sha)
  if (apiLogin) return `@${apiLogin}`

  const noreply = commit.authorEmail?.match(NOREPLY_EMAIL_RE)
  if (noreply) return `@${noreply[1]}`

  return commit.authorName ? commit.authorName : null
}

function formatLine(commit, repo, githubLogins) {
  const scopePrefix = commit.scope ? `**${commit.scope}**: ` : ""
  const author = resolveAuthor(commit, githubLogins)
  const byPart = author ? ` by ${author}` : ""
  const prPart = commit.prNumber ? ` in #${commit.prNumber}` : ""
  const shortSha = commit.sha.slice(0, 7)
  const commitLink = `([${shortSha}](https://github.com/${repo}/commit/${commit.sha}))`
  return `- ${scopePrefix}${commit.title}${byPart}${prPart} ${commitLink}`
}

async function main() {
  const opts = parseArgs(process.argv.slice(2))
  const repo = detectRepo()
  const { currentTag, prevTag } = detectTags(opts.tag)
  const rawCommits = readCommits(prevTag, currentTag)
  const githubLogins = await fetchGitHubUsernames(repo, prevTag, currentTag, rawCommits)

  const buckets = new Map(GROUPS.map((g) => [g.id, []]))
  for (const raw of rawCommits) {
    const entry = classifyCommit(raw)
    if (entry) buckets.get(entry.group).push(entry)
  }

  const lines = ["## What's Changed"]
  for (const { id, title } of GROUPS) {
    const items = buckets.get(id)
    if (!items || items.length === 0) continue
    lines.push("")
    lines.push(`### ${title}`)
    for (const item of items) {
      lines.push(formatLine(item, repo, githubLogins))
    }
  }

  if (prevTag && currentTag !== "HEAD") {
    lines.push("")
    lines.push(
      `**Full Changelog**: https://github.com/${repo}/compare/${prevTag}...${currentTag}`
    )
  }

  const body = lines.join("\n").trim() + "\n"
  if (opts.output) {
    writeFileSync(opts.output, body, "utf8")
  } else {
    process.stdout.write(body)
  }
}

await main()
