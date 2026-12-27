import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import * as ts from "typescript/unstable/ast";
import { API } from "typescript/unstable/async";
import { createVirtualFileSystem } from "typescript/unstable/fs";
import { productionGuards } from "./production-guards";

type Sources = Map<string, string>;
type Write = { file: string; line: number; table: string; verb: string; fields: string };

export function sources(revision?: string): Sources {
  const git = (args: string[], input?: string) =>
    execFileSync("git", args, { input, maxBuffer: 128 << 20 });
  const production = (path: string) =>
    /^(src\/|packages\/|server\.)/.test(path) && /\.(?:[cm]?[jt]sx?|sql)$/.test(path)
    && !/(?:^|\/)(?:tests?|__tests__|node_modules)\/|\.(?:test|spec|d)\.ts$/.test(path);
  if (!revision) {
    const paths = git(["ls-files", "-co", "--exclude-standard", "-z", "--", "src", "packages", "server.ts"])
      .toString().split("\0").filter(production);
    const deleted = new Set(git(["ls-files", "-dz"]).toString().split("\0"));
    return new Map(paths.filter(path => !deleted.has(path)).map(path => [path, readFileSync(path, "utf8")]));
  }
  const tree = git(["rev-parse", "--verify", "--end-of-options", revision + "^{tree}"]).toString().trim();
  const entries = git(["ls-tree", "-rz", tree]).toString().split("\0")
    .map(row => row.split("\t")).filter(([, path]) => path && production(path));
  const batch = git(["cat-file", "--batch"], entries.map(([meta]) => meta.split(" ")[2] + "\n").join(""));
  let offset = 0;
  return new Map(entries.map(([, path]) => {
    const start = batch.indexOf(10, offset) + 1;
    const size = Number(batch.toString("ascii", offset, start).trim().split(" ")[2]);
    if (!Number.isSafeInteger(size)) throw Error("Missing blob: " + path);
    offset = start + size + 1;
    return [path, batch.toString("utf8", start, start + size)];
  }));
}

// Resolve literal unions (including family-specific template types) against the
// inspected tree only. Never import or execute the revision under inspection.
async function writes(files: Sources, api: API) {
  const snapshot = await api.updateSnapshot({ openProject: "/audit/tsconfig.json" });
  const { program, checker } = snapshot.getProjects()[0];
  const pending: { expr: ts.Expression; emit: (name: string) => void }[] = [];
  // The checker widens string concatenations and helper returns to string.
  // Follow simple constants only; never guess a table from a variable name.
  async function literals(expr: ts.Expression, depth = 0): Promise<string[]> {
    if (depth > 6) return ["?"];
    const next = (e: ts.Expression) => literals(e, depth + 1);
    if (ts.isStringLiteralLikeNode(expr)) return [expr.text];
    if (ts.isParenthesizedExpression(expr) || ts.isAsExpression(expr)) return next(expr.expression);
    if (ts.isCallExpression(expr) && ts.isPropertyAccessExpression(expr.expression) &&
        /^(table|id|ref|raw)$/.test(expr.expression.name.text) && expr.arguments.length === 1)
      return next(expr.arguments[0]);
    const type = await checker.getTypeAtLocation(expr);
    if (type?.isStringLiteralType()) return [type.value];
    if (type?.isUnionType()) return (await type.getTypes()).map(t => t.isStringLiteralType() ? t.value : "?");
    if (ts.isBinaryExpression(expr) && expr.operatorToken.kind === ts.SyntaxKind.PlusToken) {
      const right = await next(expr.right);
      return (await next(expr.left)).flatMap(l => right.map(r => l + r));
    }
    if (ts.isTemplateExpression(expr)) return [expr.head.text + "?"];
    if (ts.isCallExpression(expr)) {
      const decl = await (await checker.getResolvedSignature(expr))?.declaration?.resolve();
      if (decl && (ts.isFunctionDeclaration(decl) || ts.isArrowFunction(decl)) && decl.body) {
        if (!ts.isBlock(decl.body)) return next(decl.body);
        const [stmt] = decl.body.statements;
        if (decl.body.statements.length === 1 && ts.isReturnStatement(stmt) && stmt.expression)
          return next(stmt.expression);
      }
    }
    if (ts.isIdentifier(expr)) {
      const decl = await (await checker.getSymbolAtLocation(expr))?.valueDeclaration?.resolve();
      if (decl && ts.isVariableDeclaration(decl) && decl.initializer && ts.isVariableDeclarationList(decl.parent)
          && decl.parent.getText().startsWith("const ")) return next(decl.initializer);
    }
    return ["?"];
  }
  const result: Write[] = [];
  for (const [file, source] of files) {
    function add(line: number, verb: string, table: string, fields: string) {
      table = table.toLowerCase().split(/\s+/)[0].split(".").at(-1)!;
      result.push({ file, line, verb, table: /^\w+$/.test(table) ? table : "?", fields: fields.toLowerCase() });
    }
    function sql(text: string, line: number, spans: ts.Expression[] = []) {
      // Preserve newlines for evidence. Ignore SQL comments, values and DDL
      // trigger headers, but inspect every statement inside a trigger body.
      const clean = text.replace(/--[^\n]*|\/\*[\s\S]*?\*\/|'(?:''|[^'])*'|"(?:""|[^"])*"|`[^`]*`|\[[^\]]*\]/g,
        token => /^["`\[]/.test(token) ? token.slice(1,-1) : token.replace(/[^\n]/g," "));
      const dml = /\b(insert(?:\s+or\s+\w+)?\s+into|replace\s+into|delete\s+from|update(?:\s+or\s+\w+)?)\s+(?:\w+\s*\.\s*)?([\w$]+)(?=\s|\(|;|$)/gi;
      for (const match of clean.matchAll(dml)) {
        let verb = match[1].toLowerCase().split(/\s/)[0];
        const tail = clean.slice(match.index! + match[0].length).split(";")[0];
        if (verb === "update" && !/^\s+(?:as\s+\w+\s+)?set\b/i.test(tail)) continue;
        const at = line + clean.slice(0,match.index).split("\n").length - 1;
        const fields = verb === "update" ? tail.split(/\bwhere\b/i)[0] :
          tail.split(/\b(?:values|select)\b/i)[0] + (tail.match(/\bdo\s+update\s+set\b[\s\S]*/i)?.[0] ?? "");
        if (/insert\s+or\s+replace/i.test(match[1])) verb = "replace";
        else if (verb === "insert" && /\bdo\s+update\s+set\b/i.test(tail)) verb = "upsert";
        const dynamic = /\$(\d+)\$/.exec(match[2]);
        const emit = (target: string) => add(at, verb, target, fields);
        const expr = dynamic && spans[Number(dynamic[1])];
        if (expr && dynamic) pending.push({ expr, emit: value => emit(match[2].replace(dynamic[0], value)) });
        else emit(match[2]);
      }
    }
    if (file.endsWith(".sql")) { sql(source, 1); continue; }
    const ast = await program.getSourceFile("/audit/" + file);
    if (!ast) throw Error("Missing source: " + file);
    const methods: Record<string,string> = { insertInto:"insert", updateTable:"update", deleteFrom:"delete", replaceInto:"replace" };
    function visit(node: ts.Node) {
      const line = () => ast!.getLineAndCharacterOfPosition(node.getStart()).line + 1;
      if (ts.isCallExpression(node) && ts.isPropertyAccessExpression(node.expression)) {
        const method = node.expression.name.text;
        if (method === "setJsonState" && node.arguments[0]) {
          pending.push({ expr: node.arguments[0], emit: key => {
            if (/^(?:cross-seed:(?:operation|registration|adding)|recovery-operation|release-selection|lifecycle|acquisition|publication|transfer|demand):/.test(key))
              add(line(), "set", "app_state", key.split(":")[0]);
          } });
        }
        const verb = methods[method];
        if (Object.hasOwn(methods, method) && node.arguments.length) {
          let chain = node;
          let keys: string[] | undefined;
          let operation = verb;
          while (ts.isPropertyAccessExpression(chain.parent) && ts.isCallExpression(chain.parent.parent)) {
            const method = chain.parent.name.text;
            chain = chain.parent.parent;
            const arg = chain.arguments[0];
            if (verb !== "insert") continue;
            if (method === "orReplace") operation = "replace";
            if (method === "onConflict" && !/\.doNothing\s*\(/.test(chain.getText())) operation = "upsert";
            if (method === "onDuplicateKeyUpdate" || /\.doUpdateSet\s*\(/.test(chain.getText())) operation = "upsert";
            if (method === "columns" && arg && ts.isArrayLiteralExpression(arg))
              keys = arg.elements.map(e => ts.isStringLiteralLikeNode(e) ? e.text : "?");
            if (method === "values" && arg && ts.isObjectLiteralExpression(arg))
              keys = arg.properties.map(p => (ts.isPropertyAssignment(p) || ts.isShorthandPropertyAssignment(p)) &&
                (ts.isIdentifier(p.name) || ts.isStringLiteralLikeNode(p.name)) ? p.name.text : "?");
          }
          const fields = operation === "insert" && keys ? "(" + keys.join(",") + ")" :
            chain.getText().replace(/\.where(?:Ref)?\([^();]*\)/g, "");
          const emit = (table: string) => add(line(), operation, table, fields);
          const expr = node.arguments[0];
          if (ts.isStringLiteral(expr)) emit(expr.text);
          else pending.push({ expr, emit });
        }
      }
      if (ts.isTemplateExpression(node)) {
        sql(node.head.text + node.templateSpans.map((s,i) => "$" + i + "$" + s.literal.text).join(""),
          line(), node.templateSpans.map(s => s.expression));
      } else if (ts.isStringLiteralLikeNode(node) && /\b(insert|replace|update|delete)\s/i.test(node.text)) {
        sql(node.text, line());
      }
      node.forEachChild(visit);
    }
    visit(ast);
  }
  for (const { expr, emit } of pending)
    for (const value of await literals(expr)) emit(value);
  return { result, guards: await productionGuards(files, program, checker) };
}

// Identity links, catalog facts and publisher evidence are projections. A
// second decision, state machine or ownership binding is not a projection.
function parallel({ table, fields, verb }: Write) {
  if (table === "app_state") return verb === "set";
  if (table.endsWith("login_attempts")) return false;
  return /^(?:\w+_)?(?:requests|demands|acquisitions|attempts|transfers|downloads|choices|versions|publications|evictions|torrent_owners)$/.test(table)
    || /\b(?:decision_json|ownership_tag|stewardship_binding_json|active_version_id|withdrawn_at|acquisition_status|publication_status|transfer_status)\b/.test(fields)
    || (/(?:request|attempt|acquisition|transfer|download|version|publication|lifecycle|choice)/.test(table)
      && /\b(?:status|state|state_json|stage|lease)\b/.test(fields) && !table.endsWith("_events"));
}

export async function inspectWrites(files: Sources) {
  const fs = createVirtualFileSystem({
    ...Object.fromEntries([...files].map(([path, source]) => ["/audit/" + path, source])),
    // The virtual tree has no node_modules. Retain explicit row types, e.g.
    // the numeric busy timeout restored after a transaction.
    "/audit/sqlite.d.ts": `
      type ReturnType<T> = T extends (...args: never[]) => infer R ? R : never;
      type Pick<T, K extends keyof T> = { [P in K]: T[P] };
      declare module "bun:sqlite" { export class Database { query<R, P>(sql: string): { get(...params: P): R | null } } }`,
    "/audit/tsconfig.json": JSON.stringify({ compilerOptions: { noLib: true, allowJs: true, strict: true,
      module: "esnext", moduleResolution: "bundler", target: "esnext",
      paths: { "@podible/*": ["./packages/*"] } } }),
  });
  const api = new API({ cwd: "/audit", fs });
  return writes(files, api).finally(() => api.close());
}

export async function audit(files: Sources) {
  const { result: all, guards } = await inspectWrites(files);
  // A one-to-one catalog extension keyed by the canonical item is different
  // from deciding membership in a request, acquisition or version.
  const extensions = new Set<string>();
  for (const [file, source] of files) {
    if (!file.endsWith(".sql")) continue;
    for (const m of source.matchAll(/create\s+table\s+(lifecycle_\w+)\s*\(\s*item_id\s+text\s+primary\s+key\s+references\s+lifecycle_items\b/gi))
      extensions.add(m[1].toLowerCase());
  }
  const core = all.filter(w => w.table.startsWith("lifecycle_") && w.table !== "lifecycle_installation"
    && !(extensions.has(w.table) && w.verb === "insert" && /^\s*\(\s*item_id(?:\s*,\s*\w+_id)+\s*\)\s*$/.test(w.fields)));
  const shared = core.filter(w => w.file.startsWith("packages/lifecycle/") && w.table !== "lifecycle_events");
  // The revision-61 converter is reachable only while installing the schema.
  // It cannot satisfy the requirement for a live writer, or own a live table.
  const runtime = all.filter(w => w.file !== "src/db/operation-upgrade.ts");
  const owners = new Map<string, Set<string>>();
  for (const w of runtime) {
    if (w.table === "lifecycle_events" && w.verb === "insert") continue;
    if (!owners.has(w.table)) owners.set(w.table, new Set());
    owners.get(w.table)!.add(w.file);
  }
  function check(id: string, label: string, violations: Write[]) {
    const evidence = new Map<string,string>();
    for (const w of violations) {
      const key = w.table + " " + w.file;
      if (!evidence.has(key)) evidence.set(key, w.table + " " + w.verb + " " + w.file + ":" + w.line);
    }
    return { id, label, pass: !violations.length,
      detail: violations.length ? [...evidence.values()].sort().join("; ") : all.length + " writes inspected" };
  }
  // A single token write must not let a missing or invisible store pass.
  const required = ["lifecycle_requests", "lifecycle_acquisitions", "lifecycle_transfers",
    "lifecycle_versions", "lifecycle_publications", "lifecycle_removals", "lifecycle_reuse_operations",
    "operations"];
  const missing = required.flatMap(table => {
    const writes = (table.startsWith("lifecycle_") ? shared : runtime).filter(w => w.table === table);
    return ["insert", "update"].filter(verb => !writes.some(w => w.verb === verb || w.verb === "upsert"))
      .map(verb => table + " " + verb);
  });
  return [
    { id: "WR01", label: "Lifecycle authority present", pass: shared.length > 0,
      detail: shared.length + " shared state writes of " + core.length + " lifecycle writes" },
    check("WR02", "Lifecycle writes stay in the shared store", core.filter(w => !w.file.startsWith("packages/lifecycle/"))),
    check("WR03", "One writer module per mutable lifecycle table", core.filter(w => (owners.get(w.table)?.size ?? 0) > 1)),
    check("WR04", "Domain projections do not own parallel lifecycle state",
      all.filter(w => !w.table.startsWith("lifecycle_") && parallel(w))),
    check("WR05", "One writer module per execution table",
      runtime.filter(w => ["jobs","job_commands","job_executions"].includes(w.table) ||
        (w.table === "operations" && owners.get(w.table)!.size > 1))),
    check("WR06", "All write targets resolved", all.filter(w => w.table === "?")),
    { id: "WR07", label: "Lifecycle and execution creation and update owners present", pass: !missing.length,
      detail: missing.length ? "Missing: " + missing.join(", ") : required.join(", ") },
    ...guards,
  ];
}

if (import.meta.main) console.log(JSON.stringify(await audit(sources(process.argv[2]))));
