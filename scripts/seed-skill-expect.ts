// Rebuild the `auto` section of skills.expect.json by scanning local SKILL.md
// files for mentions of other installed skill names. Preserves `declared` and
// `bypass_patterns` untouched so hand-curated overrides survive re-seeding.
//
// Usage:
//   bun scripts/seed-skill-expect.ts
//   bun scripts/seed-skill-expect.ts --dir ~/Code/tstack/skills --dir ~/Code/b-stack/skills
//   bun scripts/seed-skill-expect.ts --out skills.expect.json

import { Glob } from "bun";
import { basename, dirname, resolve } from "node:path";

export interface BypassPattern {
  label: string;
  /** "exec" matches shell/command tool inputs (default); "tool_name" matches invoked tool names. */
  target?: "exec" | "tool_name";
  regex: string;
}

export interface DeclaredExpectedEntry {
  skill: string;
  bypass_patterns?: BypassPattern[];
}

export interface DeclaredSkillSpec {
  triggers?: string[];
  expected: Array<string | DeclaredExpectedEntry>;
}

export interface SkillExpectConfig {
  version: 1;
  seeded_at?: string;
  auto_sources?: string[];
  bypass_patterns: Record<string, BypassPattern[]>;
  declared: Record<string, DeclaredSkillSpec>;
  auto: Record<string, string[]>;
}

export interface SkillDoc {
  name: string;
  content: string;
}

export const DEFAULT_SKILL_DIRS = [
  "~/.claude/skills",
  "~/.agents/skills",
  "~/.codex/skills",
];

function expandHome(p: string, home = process.env.HOME ?? ""): string {
  if (p === "~") return home;
  if (p.startsWith("~/")) return `${home}${p.slice(1)}`;
  return p;
}

function escapeRegExp(s: string): string {
  return s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

/** Extract skill name from YAML frontmatter `name:` or fall back to its parent directory name. */
export function extractSkillName(content: string, filePath: string): string {
  const fm = /^---\r?\n([\s\S]*?)\r?\n---/.exec(content);
  if (fm) {
    const m = /^name:\s*["']?([A-Za-z0-9_.-]+)["']?\s*$/m.exec(fm[1]!);
    if (m?.[1]) return m[1];
  }
  return basename(dirname(filePath));
}

/**
 * Derive automatic expected child skills by scanning each skill's SKILL.md
 * content for whole-token mentions of other installed skill names.
 * Noisy by design; callers label these entries `"auto"`.
 */
export function deriveAutoExpectations(docs: SkillDoc[]): Record<string, string[]> {
  const byName = new Map<string, string>();
  for (const d of docs) {
    const prev = byName.get(d.name);
    byName.set(d.name, prev ? `${prev}\n${d.content}` : d.content);
  }
  const names = [...byName.keys()].sort();
  const patterns = new Map<string, RegExp>(
    names.map((n) => [n, new RegExp(`(?<![A-Za-z0-9_-])${escapeRegExp(n)}(?![A-Za-z0-9_-])`)]),
  );

  const auto: Record<string, string[]> = {};
  for (const parent of names) {
    const body = byName.get(parent)!;
    const refs: string[] = [];
    for (const candidate of names) {
      if (candidate === parent) continue;
      if (patterns.get(candidate)!.test(body)) refs.push(candidate);
    }
    if (refs.length) auto[parent] = refs;
  }
  return auto;
}

/** Merge newly derived `auto` entries into an existing config without touching `declared` or `bypass_patterns`. */
export function mergeSeedConfig(
  existing: Partial<SkillExpectConfig> | null,
  auto: Record<string, string[]>,
  autoSources: string[],
  seededAt = new Date().toISOString(),
): SkillExpectConfig {
  return {
    version: 1,
    seeded_at: seededAt,
    auto_sources: autoSources,
    bypass_patterns: existing?.bypass_patterns ?? {},
    declared: existing?.declared ?? {},
    auto,
  };
}

async function scanSkillDirs(dirs: string[]): Promise<{ docs: SkillDoc[]; scannedLabels: string[] }> {
  const docs: SkillDoc[] = [];
  const scannedLabels: string[] = [];
  const home = process.env.HOME ?? "";

  for (const rawDir of dirs) {
    const absDir = resolve(expandHome(rawDir, home));
    let foundAny = false;
    try {
      const glob = new Glob("**/SKILL.md");
      for await (const rel of glob.scan({ cwd: absDir, absolute: true, followSymlinks: true })) {
        const content = await Bun.file(rel).text();
        const name = extractSkillName(content, rel);
        docs.push({ name, content });
        foundAny = true;
      }
    } catch {
      // Directory does not exist or is unreadable; skip quietly.
    }
    if (foundAny) {
      const label = home && absDir.startsWith(home) ? `~${absDir.slice(home.length)}` : rawDir;
      if (!scannedLabels.includes(label)) scannedLabels.push(label);
    }
  }
  return { docs, scannedLabels };
}

function parseCliArgs(argv: string[]): { dirs: string[]; outPath: string; replaceDirs: boolean } {
  const extraDirs: string[] = [];
  let outPath = resolve(dirname(import.meta.dir), "skills.expect.json");
  let replaceDirs = false;
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]!;
    if (a === "--dir" && argv[i + 1]) extraDirs.push(argv[++i]!);
    else if (a === "--only-dirs") replaceDirs = true;
    else if (a === "--out" && argv[i + 1]) outPath = resolve(argv[++i]!);
  }
  const dirs = replaceDirs ? extraDirs : [...DEFAULT_SKILL_DIRS, ...extraDirs];
  return { dirs, outPath, replaceDirs };
}

if (import.meta.main) {
  const { dirs, outPath } = parseCliArgs(process.argv.slice(2));
  const { docs, scannedLabels } = await scanSkillDirs(dirs);
  const auto = deriveAutoExpectations(docs);

  let existing: Partial<SkillExpectConfig> | null = null;
  const outFile = Bun.file(outPath);
  if (await outFile.exists()) {
    existing = (await outFile.json()) as Partial<SkillExpectConfig>;
  }

  const merged = mergeSeedConfig(existing, auto, scannedLabels);
  await Bun.write(outPath, `${JSON.stringify(merged, null, 2)}\n`);
  console.log(
    `Seeded ${outPath}: scanned ${docs.length} SKILL.md files from [${scannedLabels.join(", ")}], ` +
      `${Object.keys(auto).length} auto entries, ${Object.keys(merged.declared).length} declared entries.`,
  );
}
