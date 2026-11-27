export type Schema = Record<string, unknown>;

export interface Procedure {
  path: string;
  kind: "query" | "mutation" | "subscription";
  inputSchema: Schema;
  outputSchema?: Schema;
  description?: string;
  upstreamValidation?: string[];
}

export interface Manifest {
  version: 1;
  procedures: Procedure[];
}

const pathPattern = /^[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)*$/;

export function readManifest(raw: Buffer): Manifest {
  if (raw.byteLength > 4 * 1024 * 1024) throw new Error("manifest exceeds maximum size");
  const document: unknown = JSON.parse(raw.toString("utf8"));
  if (!record(document) || document.version !== 1 || !Array.isArray(document.procedures)) {
    throw new Error("invalid manifest version or procedure list");
  }
  const paths = new Set<string>();
  for (const procedure of document.procedures) {
    if (!record(procedure) || typeof procedure.path !== "string" || !pathPattern.test(procedure.path) ||
        paths.has(procedure.path) || !["query", "mutation", "subscription"].includes(String(procedure.kind)) ||
        !record(procedure.inputSchema) || procedure.inputSchema.type !== "object" ||
        (procedure.outputSchema !== undefined && !record(procedure.outputSchema)) ||
        (procedure.description !== undefined && typeof procedure.description !== "string") ||
        (procedure.upstreamValidation !== undefined && (!Array.isArray(procedure.upstreamValidation) ||
          procedure.upstreamValidation.some((item: unknown) => typeof item !== "string")))) {
      throw new Error("invalid or duplicate procedure");
    }
    paths.add(procedure.path);
  }
  return document as unknown as Manifest;
}

function record(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

export function exportManifest(procedures: Procedure[]): string {
  const document = { version: 1, procedures };
  readManifest(Buffer.from(JSON.stringify(document)));
  return JSON.stringify(document, null, 2);
}
