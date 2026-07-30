/**
 * Structured JSON logger.
 *
 * One JSON object per line so `docker logs` output is directly ingestible by
 * Loki / CloudWatch / ELK. Every consensus-relevant log line carries node_id,
 * term and role, which is what makes the chaos experiment transcripts
 * reconstructable after the fact.
 */

export const LEVELS = { debug: 10, info: 20, warn: 30, error: 40 } as const;
export type Level = keyof typeof LEVELS;

export type LogFields = Record<string, unknown>;

export type Logger = {
  debug(msg: string, fields?: LogFields): void;
  info(msg: string, fields?: LogFields): void;
  warn(msg: string, fields?: LogFields): void;
  error(msg: string, fields?: LogFields): void;
  child(bindings: LogFields): Logger;
  setContextProvider(provider: () => LogFields): void;
};

export type LoggerOptions = {
  level?: Level;
  bindings?: LogFields;
  /** Injected for tests; defaults to writing a line to stdout. */
  sink?: (line: string) => void;
  /** Injected for tests so log timestamps stay deterministic. */
  clock?: () => number;
};

function serialiseError(value: unknown): unknown {
  if (value instanceof Error) {
    return { name: value.name, message: value.message, stack: value.stack };
  }
  return value;
}

export function createLogger(options: LoggerOptions = {}): Logger {
  const level = options.level ?? 'info';
  const threshold = LEVELS[level] ?? LEVELS.info;
  const sink = options.sink ?? ((line: string) => process.stdout.write(line + '\n'));
  const clock = options.clock ?? Date.now;
  const bindings = options.bindings ?? {};
  let contextProvider: (() => LogFields) | null = null;

  const emit = (lvl: Level, msg: string, fields?: LogFields): void => {
    if (LEVELS[lvl] < threshold) return;
    const context = contextProvider ? contextProvider() : {};
    const record: Record<string, unknown> = {
      ts: new Date(clock()).toISOString(),
      level: lvl,
      msg,
      ...bindings,
      ...context,
    };
    if (fields) {
      for (const [key, value] of Object.entries(fields)) {
        record[key] = key === 'err' || key === 'error' ? serialiseError(value) : value;
      }
    }
    try {
      sink(JSON.stringify(record));
    } catch {
      sink(JSON.stringify({ ts: new Date(clock()).toISOString(), level: 'error', msg: 'log serialisation failed' }));
    }
  };

  const logger: Logger = {
    debug: (msg, fields) => emit('debug', msg, fields),
    info: (msg, fields) => emit('info', msg, fields),
    warn: (msg, fields) => emit('warn', msg, fields),
    error: (msg, fields) => emit('error', msg, fields),
    child: (extra) => {
      const childLogger = createLogger({ ...options, level, bindings: { ...bindings, ...extra } });
      if (contextProvider) childLogger.setContextProvider(contextProvider);
      return childLogger;
    },
    setContextProvider: (provider) => {
      contextProvider = provider;
    },
  };
  return logger;
}

export const nullLogger: Logger = createLogger({ level: 'error', sink: () => {} });
