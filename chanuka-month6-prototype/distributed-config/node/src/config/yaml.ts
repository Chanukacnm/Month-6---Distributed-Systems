/**
 * Minimal YAML-subset parser.
 *
 * The node ships with zero runtime dependencies so that the container image is
 * reproducible and buildable without a registry. Rather than pull in js-yaml
 * for a 60-line config file we parse the subset we actually use:
 *
 *   - nested mappings (2-space indentation)
 *   - block sequences (`- item`)
 *   - scalars: string / number / boolean / null
 *   - single and double quoted strings
 *   - `#` comments (full line and trailing, outside quotes)
 *   - `${ENV_VAR:-default}` interpolation
 *
 * Anything outside that subset (anchors, flow maps, multi-line blocks) throws,
 * so a config file we cannot fully understand fails loudly at boot instead of
 * silently losing settings.
 */

export type YamlValue = string | number | boolean | null | YamlValue[] | { [key: string]: YamlValue };

const UNSUPPORTED = /^[&*!|>]|^\{|^\[/;

type Line = { indent: number; text: string; lineNo: number };

/** Strips comments that are not inside a quoted scalar. */
function stripComment(raw: string): string {
  let quote: string | null = null;
  for (let i = 0; i < raw.length; i++) {
    const ch = raw[i];
    if (quote) {
      if (ch === quote) quote = null;
      continue;
    }
    if (ch === '"' || ch === "'") {
      quote = ch;
      continue;
    }
    // A '#' only starts a comment when preceded by whitespace or line start.
    if (ch === '#' && (i === 0 || /\s/.test(raw[i - 1] as string))) {
      return raw.slice(0, i);
    }
  }
  return raw;
}

function interpolateEnv(input: string, env: NodeJS.ProcessEnv): string {
  // ${VAR}, ${VAR:-default}
  return input.replace(/\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}/g, (_match, name: string, fallback?: string) => {
    const value = env[name];
    if (value !== undefined && value !== '') return value;
    return fallback ?? '';
  });
}

function coerceScalar(token: string): YamlValue {
  const trimmed = token.trim();
  if (trimmed === '') return '';
  if ((trimmed.startsWith('"') && trimmed.endsWith('"') && trimmed.length > 1) ||
      (trimmed.startsWith("'") && trimmed.endsWith("'") && trimmed.length > 1)) {
    return trimmed.slice(1, -1);
  }
  if (trimmed === 'null' || trimmed === '~') return null;
  if (trimmed === 'true' || trimmed === 'yes') return true;
  if (trimmed === 'false' || trimmed === 'no') return false;
  if (/^-?\d+$/.test(trimmed)) return Number.parseInt(trimmed, 10);
  if (/^-?\d*\.\d+$/.test(trimmed)) return Number.parseFloat(trimmed);
  if (UNSUPPORTED.test(trimmed)) {
    throw new Error(`unsupported YAML construct: ${trimmed}`);
  }
  return trimmed;
}

function tokenize(source: string, env: NodeJS.ProcessEnv): Line[] {
  const lines: Line[] = [];
  source.split(/\r?\n/).forEach((raw, i) => {
    const withoutComment = stripComment(raw);
    if (withoutComment.trim() === '') return;
    const indent = withoutComment.length - withoutComment.trimStart().length;
    if (indent % 2 !== 0) {
      throw new Error(`line ${i + 1}: indentation must be a multiple of 2 spaces`);
    }
    lines.push({ indent, text: interpolateEnv(withoutComment.trim(), env), lineNo: i + 1 });
  });
  return lines;
}

/** Parses a block starting at `cursor.i` whose members share `indent`. */
function parseBlock(lines: Line[], cursor: { i: number }, indent: number): YamlValue {
  const first = lines[cursor.i];
  if (!first) return null;

  if (first.text.startsWith('- ') || first.text === '-') {
    const items: YamlValue[] = [];
    while (cursor.i < lines.length) {
      const line = lines[cursor.i] as Line;
      if (line.indent < indent) break;
      if (line.indent > indent) throw new Error(`line ${line.lineNo}: unexpected indentation in sequence`);
      if (!line.text.startsWith('-')) break;
      const inline = line.text.slice(1).trim();
      cursor.i++;
      if (inline === '') {
        const next = lines[cursor.i];
        if (next && next.indent > indent) items.push(parseBlock(lines, cursor, next.indent));
        else items.push(null);
      } else {
        items.push(coerceScalar(inline));
      }
    }
    return items;
  }

  const map: Record<string, YamlValue> = {};
  while (cursor.i < lines.length) {
    const line = lines[cursor.i] as Line;
    if (line.indent < indent) break;
    if (line.indent > indent) throw new Error(`line ${line.lineNo}: unexpected indentation in mapping`);
    const separator = line.text.indexOf(':');
    if (separator === -1) throw new Error(`line ${line.lineNo}: expected "key: value"`);
    const key = line.text.slice(0, separator).trim();
    const rest = line.text.slice(separator + 1).trim();
    cursor.i++;
    if (rest === '') {
      const next = lines[cursor.i];
      map[key] = next && next.indent > indent ? parseBlock(lines, cursor, next.indent) : null;
    } else {
      map[key] = coerceScalar(rest);
    }
  }
  return map;
}

export function parseYaml(source: string, env: NodeJS.ProcessEnv = process.env): YamlValue {
  const lines = tokenize(source, env);
  if (lines.length === 0) return {};
  const cursor = { i: 0 };
  const value = parseBlock(lines, cursor, lines[0]!.indent);
  if (cursor.i !== lines.length) {
    throw new Error(`line ${lines[cursor.i]!.lineNo}: could not parse remainder of document`);
  }
  return value;
}
