/** Schema-aware Parquet column selection helpers. */

export type ColumnSelection = {
  columns: string[];
  missing: string[];
};

export function normalizeColumnNames(names: readonly unknown[]): string[] {
  const seen = new Set<string>();
  const result: string[] = [];
  for (const name of names) {
    if (typeof name !== "string" || name.length === 0 || seen.has(name)) {
      continue;
    }
    seen.add(name);
    result.push(name);
  }
  return result;
}

/**
 * Request only columns that exist in the actual file schema. Requested order
 * is preserved; extra available columns are not read.
 */
export function selectExistingColumns(
  requested: readonly string[],
  available: readonly string[],
): ColumnSelection {
  const availableSet = new Set(available);
  const columns: string[] = [];
  const missing: string[] = [];
  const seen = new Set<string>();
  for (const name of requested) {
    if (typeof name !== "string" || seen.has(name)) continue;
    seen.add(name);
    if (availableSet.has(name)) columns.push(name);
    else missing.push(name);
  }
  return { columns, missing };
}

export function missingRequiredColumns(
  required: readonly string[],
  available: readonly string[],
): string[] {
  const availableSet = new Set(available);
  return required.filter((name) => !availableSet.has(name));
}

export function describeUnavailableColumns(input: {
  source?: string;
  episodeId?: number | string;
  required: readonly string[];
  available: readonly string[];
  codec?: string;
}): string | null {
  const missing = missingRequiredColumns(input.required, input.available);
  if (missing.length === 0) return null;
  const location = [
    input.episodeId !== undefined ? `Episode ${input.episodeId}` : null,
    input.source || null,
  ]
    .filter(Boolean)
    .join(" · ");
  return `${location ? `${location}：` : ""}缺少必要列 ${missing.join(", ")}`;
}

/** Extra context for a failed Parquet read; preserves codec/corruption cause. */
export function describeParquetReadFailure(input: {
  source?: string;
  episodeId?: number | string;
  error: unknown;
}): string {
  const message =
    input.error instanceof Error ? input.error.message : String(input.error);
  const location = [
    input.episodeId !== undefined ? `Episode ${input.episodeId}` : null,
    input.source || null,
  ]
    .filter(Boolean)
    .join(" · ");
  return `${location ? `${location}：` : ""}Parquet 读取失败：${message}`;
}
