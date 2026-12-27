import { dirname, resolve } from "node:path";
import * as ts from "typescript/unstable/ast";
import { SymbolFlags, TypeFlags, type Checker, type Program } from "typescript/unstable/async";

const assembly = new Set(["src/repo.ts", "src/runtime/worker-bootstrap.ts", "server.ts"]);
const native = new Set(["prepare", "query", "exec", "run"]);
const statements = /\b(?:select|with|insert|update|replace|delete|pragma|create|alter|drop|begin|commit|rollback)\b/i;

function clean(text: string) {
  return text.replace(/--[^\n]*|\/\*[\s\S]*?\*\/|'(?:''|[^'])*'|"(?:""|[^"])*"|`[^`]*`|\[[^\]]*\]/g,
    s => /^(?:--|\/\*)/.test(s) ? " " : "quoted");
}

// Check every statement, not just a DDL/pragma prefix. The writer pass
// independently attributes mutations inside static trigger definitions.
function setup(text: string, catalog?: string) {
  const parts = clean(text).replace(/\bcreate\s+(?:temp(?:orary)?\s+)?trigger\b[^;]*?\bbegin\b[\s\S]*?;\s*end\s*;/gi, "CREATE TRIGGER;")
    .split(";").map(s => s.trim()).filter(Boolean);
  return parts.length > 0 && parts.every((part, index) => {
    // The installed catalog includes one fixed schema-version marker.
    if (text === catalog && part === "INSERT INTO operation_cutover VALUES (1)" &&
        parts[index - 1] === "CREATE TABLE operation_cutover(version INTEGER PRIMARY KEY) STRICT") return true;
    if (/^create\s+(?:unique\s+)?(?:index|view)\s|^create trigger$|^(?:alter|drop)\s+(?:index|table|view|trigger)\s/i.test(part)) return true;
    if (/^create\s+(?:temp(?:orary)?\s+)?table\s/i.test(part)) return !/\bas\s+(?:with|select)\b/i.test(part);
    if (/^(?:begin(?:\s+(?:immediate|exclusive|deferred))?|end|commit|rollback)(?:\s+transaction)?$/i.test(part)) return true;
    if (/^pragma\s+foreign_key_check$/i.test(part)) return true;
    if (/^pragma\s+(?:foreign_keys|busy_timeout|journal_mode|synchronous|temp_store|cache_size|wal_autocheckpoint|user_version|table_x?info|index_(?:list|info)|foreign_key_list)\b/i.test(part))
      return !/\b(?:select|insert|update|delete|with)\b/i.test(part);
    if (!/^select\b/i.test(part)) return false;
    const relations = [...part.matchAll(/\b(?:from|join)\s+(\w+)/gi)];
    return relations.length > 0 && relations.every(m => /^(?:sqlite_(?:schema|master)|pragma_(?:table_x?info|foreign_key_list|index_(?:list|x?info)))$/i.test(m[1]))
      && !/\bfrom\s+(?:sqlite_\w+|pragma_\w+\([^)]*\))(?:\s+(?:as\s+)?\w+)?\s*,/i.test(part)
      && !/\b(?:union|except|intersect)\b/i.test(part);
  });
}

function member(node: ts.Node) {
  if (ts.isPropertyAccessExpression(node)) return node.name.text;
  if (ts.isElementAccessExpression(node) && ts.isStringLiteralLikeNode(node.argumentExpression)) return node.argumentExpression.text;
}

function constValue(node: ts.Node | undefined) {
  if (!node) return;
  if (ts.isPropertyAssignment(node)) return node.initializer;
  if (ts.isVariableDeclaration(node) && ts.isVariableDeclarationList(node.parent) &&
      /^const\b/.test(node.parent.getText())) return node.initializer;
}

// Resolve structural SQL without running application code. Reject unknown
// parameters, mutable strings and unresolved interpolations. Only literal
// choices (e.g. "movie" | "tv") may contribute to a fragment.
function structuralSql(files: Map<string, string>, checker: Checker) {
  async function property(expr: ts.Expression, name: string) {
    const type = await checker.getTypeAtLocation(expr);
    return type && (await checker.getPropertyOfType(type, name))?.valueDeclaration?.resolve();
  }
  async function declaration(expr: ts.Expression) {
    let symbol = await checker.getSymbolAtLocation(ts.isPropertyAccessExpression(expr) ? expr.name : expr);
    if (symbol && (symbol.flags & SymbolFlags.Alias)) symbol = await checker.getAliasedSymbol(symbol);
    return symbol?.valueDeclaration?.resolve();
  }
  type Bindings = Map<ts.Node, string>;
  async function read(expr: ts.Expression, mode: "setup" | "fragment", bindings: Bindings = new Map(), depth = 0): Promise<string | undefined> {
    if (depth > 36) return;
    const next = (child: ts.Expression) => read(child, mode, bindings, depth + 1);
    async function value(decl: ts.Node | undefined): Promise<string | undefined> {
      if (!decl || depth > 36) return;
      if (bindings.has(decl)) return bindings.get(decl);
      const init = constValue(decl);
      if (init) return next(init);
      if (ts.isShorthandPropertyAssignment(decl))
        return value(await (await checker.getShorthandAssignmentValueSymbol(decl))?.valueDeclaration?.resolve());
      if (ts.isBindingElement(decl) && ts.isVariableDeclaration(decl.parent.parent)) {
        const object = constValue(decl.parent.parent);
        const name = decl.propertyName ?? decl.name;
        if (object && name) return value(await property(object, name.getText()));
      }
    }
    if (ts.isStringLiteralLikeNode(expr) || ts.isNumericLiteral(expr)) return expr.text;
    if (ts.isPrefixUnaryExpression(expr) && ts.isNumericLiteral(expr.operand)) return expr.getText();
    if (ts.isAsExpression(expr) || ts.isParenthesizedExpression(expr) || ts.isNonNullExpression(expr)
        || ts.isSatisfiesExpression(expr)) return next(expr.expression);
    // Upgrades reuse the same catalog DDL as a fresh installation. Recognize
    // only these literal extractions and still check each extracted statement.
    if (mode === "setup" && ts.isElementAccessExpression(expr) && ts.isCallExpression(expr.expression)) {
      const call = expr.expression;
      const access = call.expression;
      if (ts.isPropertyAccessExpression(access) && access.name.text === "match" && call.arguments.length === 1) {
        const source = await next(access.expression);
        const index = expr.argumentExpression.getText();
        const pattern = call.arguments[0]!.getText();
        for (const [allowed, group] of [
          [/-- Operation storage([\s\S]*?)-- End operation storage/, 1],
          [/CREATE TRIGGER eviction_bindings[\s\S]*?(?=CREATE TRIGGER eviction_resource_delete)/, 0],
        ] as const) {
          if (source !== undefined && pattern === String(allowed) && index === String(group))
            return source.match(allowed)?.[group];
        }
      }
    }
    if (ts.isTemplateExpression(expr)) {
      let value = expr.head.text;
      for (const span of expr.templateSpans) {
        const part = await next(span.expression);
        if (part === undefined) return;
        value += part + span.literal.text;
      }
      return value;
    }
    if (ts.isBinaryExpression(expr) && expr.operatorToken.kind === ts.SyntaxKind.PlusToken) {
      const left = await next(expr.left), right = await next(expr.right);
      return left === undefined || right === undefined ? undefined : left + right;
    }
    if (mode === "fragment" && ts.isConditionalExpression(expr)) {
      const a = await next(expr.whenTrue), b = await next(expr.whenFalse);
      if (a !== undefined && b !== undefined) return a + " " + b;
      return;
    }
    if (ts.isCallExpression(expr)) {
      const arg = expr.arguments[0];
      if (ts.isPropertyAccessExpression(expr.expression) && expr.expression.name.text === "repeat" &&
          ts.isStringLiteralLikeNode(expr.expression.expression) && arg && ts.isNumericLiteral(arg) && Number(arg.text) < 1024)
        return expr.expression.expression.text.repeat(Number(arg.text));
      if (mode === "setup" && expr.expression.getText() === "readFileSync" && arg && ts.isNewExpression(arg)
          && arg.expression.getText() === "URL" && arg.arguments?.[1]?.getText() === "import.meta.url"
          && ts.isStringLiteralLikeNode(arg.arguments[0])) {
        const path = resolve(dirname(expr.getSourceFile().fileName), arg.arguments[0].text);
        if (path.endsWith(".sql")) return files.get(path.slice("/audit/".length));
      }
      const fn = await (await checker.getResolvedSignature(expr))?.declaration?.resolve();
      if (!fn || !(ts.isFunctionDeclaration(fn) || ts.isArrowFunction(fn) || ts.isFunctionExpression(fn)) || !fn.body) return;
      const env = new Map(bindings);
      for (const [i, param] of fn.parameters.entries()) {
        const actual = expr.arguments[i] ?? param.initializer;
        if (actual) {
          const part = await next(actual);
          if (part !== undefined) env.set(param, part);
        }
      }
      const body = fn.body;
      const returns: ts.Expression[] = [];
      function visit(node: ts.Node) {
        if (ts.isReturnStatement(node) && node.expression) returns.push(node.expression);
        else if (!ts.isFunctionLikeDeclaration(node)) node.forEachChild(visit);
      }
      if (ts.isBlock(body)) visit(body);
      else returns.push(body);
      if (!returns.length || (mode === "setup" && returns.length !== 1)) return;
      const values = await Promise.all(returns.map(r => read(r, mode, env, depth + 1)));
      if (!values.includes(undefined)) return values.join(" ");
      return;
    }
    if (mode === "fragment" && ts.isElementAccessExpression(expr)) {
      const key = await checker.getTypeAtLocation(expr.argumentExpression);
      const keys = key?.isUnionType() ? await key.getTypes() : key ? [key] : [];
      const type = await checker.getTypeAtLocation(expr.expression);
      if (!type) return;
      const fields = keys.length && keys.every(k => k.isStringLiteralType())
        ? await Promise.all(keys.map(k => property(expr.expression, k.value)))
        : await Promise.all((await checker.getPropertiesOfType(type)).map(p => p.valueDeclaration?.resolve()));
      if (!fields.length) return;
      const values = await Promise.all(fields.map(value));
      if (!values.includes(undefined)) return values.join(" ");
    }
    if (ts.isIdentifier(expr) || ts.isPropertyAccessExpression(expr)) {
      const decl = await declaration(expr);
      const result = await value(decl);
      if (result !== undefined) return result;
      if (mode === "fragment" && ts.isPropertyAccessExpression(expr) && expr.name.text === "length")
        return (await next(expr.expression))?.length.toString();
      if (mode === "fragment" && decl && ts.isParameterDeclaration(decl)) {
        const type = await checker.getTypeAtLocation(expr);
        if (type?.isStringLiteralType()) return type.value;
        if (type?.isUnionType()) {
          const members = await type.getTypes();
          if (members.every(t => t.isStringLiteralType())) return members.map(t => t.value).join(" ");
        }
      }
    }
  }
  return read;
}

export async function productionGuards(files: Map<string, string>, program: Program, checker: Checker) {
  const read = structuralSql(files, checker);
  const catalog = files.get("src/db/catalog.sql");
  const access: string[] = [], bypass: string[] = [], unsafe: string[] = [];
  const trees = new Map<string, ts.SourceFile>();
  const contracts = new Set(["Access", "Stores"]);
  for (const [file, source] of files) {
    if (file.endsWith(".sql")) {
      if (!setup(source, catalog)) bypass.push(file + ": non-schema SQL");
      continue;
    }
    const ast = await program.getSourceFile("/audit/" + file);
    if (!ast) throw Error("Missing source: " + file);
    trees.set(file, ast);
    for (const statement of ast.statements) {
      if ((ts.isTypeAliasDeclaration(statement) || ts.isInterfaceDeclaration(statement))
          && statement.typeParameters?.[0]?.constraint?.getText() === "StoreKey")
        contracts.add(statement.name.text);
    }
  }
  for (const [file, ast] of trees) {
    const ports = new Set(contracts);
    const storeKeys = new Set(["StoreKey"]);
    const tags = new Set(["sql"]);
    const connections = new Set(["db", "database", "sqlite"]);
    const pending: (() => Promise<void>)[] = [];
    function report(errors: string[], node: ts.Node, message: string) {
      const line = ast.getLineAndCharacterOfPosition(node.getStart()).line + 1;
      errors.push(file + ":" + line + " " + message);
    }
    function connection(expr: ts.Expression) {
      return connections.has(member(expr) ?? expr.getText()) || /^new (?:Database|SQLite)\b/.test(expr.getText());
    }
    function collect(node: ts.Node) {
      if (ts.isImportSpecifier(node)) {
        const original = node.propertyName?.text ?? node.name.text;
        if (contracts.has(original)) ports.add(node.name.text);
        if (original === "StoreKey") storeKeys.add(node.name.text);
        if (original === "sql") tags.add(node.name.text);
      }
      if (ts.isVariableDeclaration(node) || ts.isParameterDeclaration(node) || ts.isPropertyDeclaration(node)) {
        if (ts.isIdentifier(node.name) && (node.type?.getText().match(/\bDatabase\b/) ||
            (node.initializer && connection(node.initializer)))) connections.add(node.name.text);
        if (ts.isIdentifier(node.name) && node.initializer && tags.has(node.initializer.getText())) tags.add(node.name.text);
      }
      node.forEachChild(collect);
    }
    collect(ast);

    function visit(node: ts.Node) {
      if (ts.isTypeParameterDeclaration(node) && node.constraint?.getText() === "StoreKey" && node.defaultType)
        report(access, node, "store keys must be required");
      if (ts.isTypeReferenceNode(node) && storeKeys.has(node.typeName.getText().split(".").at(-1)!) &&
          !(ts.isTypeParameterDeclaration(node.parent) && node.parent.constraint === node))
        report(access, node, "catch-all store key");
      if (!assembly.has(file)) {
        if (ts.isIdentifier(node) && /^(BooksRepo|Repository)$/.test(node.text))
          report(access, node, node.text);
        if (ts.isStringLiteralLikeNode(node) && node.text.startsWith(".") &&
            resolve("/", dirname(file), node.text).replace(/\.[cm]?[jt]s$/, "") === "/src/repo" &&
            (ts.isImportDeclaration(node.parent) || ts.isExportDeclaration(node.parent) ||
              ts.isLiteralTypeNode(node.parent) || ts.isCallExpression(node.parent) || ts.isExternalModuleReference(node.parent)))
          report(access, node, "assembly import");
      }
      if (ts.isTypeReferenceNode(node) || ts.isExpressionWithTypeArguments(node) || ts.isImportTypeNode(node)) {
        const name = ts.isTypeReferenceNode(node) ? node.typeName : ts.isImportTypeNode(node) ? node.qualifier : node.expression;
        const port = name?.getText().split(".").at(-1);
        if (port && ports.has(port)) {
          const keys = node.typeArguments?.[0];
          let parent: ts.Node | undefined = node.parent;
          while (parent && !ts.isTypeAliasDeclaration(parent) && !ts.isInterfaceDeclaration(parent)) parent = parent.parent;
          const param = parent?.typeParameters?.[0];
          const forwards = param && param.constraint?.getText() === "StoreKey" && param.name.text === keys?.getText();
          if (!forwards) pending.push(async () => {
            const type = keys && await checker.getTypeAtLocation(keys);
            const parts = type?.isUnionType() ? await type.getTypes() : type ? [type] : [];
            const explicit = parts.length && (await Promise.all(parts.map(async t => {
              if (!t.isTypeParameter()) return t.isStringLiteralType();
              const bound = await checker.getBaseConstraintOfType(t);
              return bound?.isStringLiteralType() ||
                (bound?.isUnionType() && (await bound.getTypes()).every(k => k.isStringLiteralType()));
            }))).every(Boolean);
            if (!keys || !explicit || /\b(?:StoreKey|keyof|any)\b/.test(keys.getText())) {
              // An unrelated local generic named Access is not a store port.
              if (!keys && name && (await checker.getSymbolAtLocation(name))?.flags === SymbolFlags.TypeParameter) return;
              report(access, node, "expected explicit store keys: " + node.getText().slice(0, 90));
            }
          });
        }
      }

      if (ts.isBindingElement(node) && node.name && ts.isVariableDeclaration(node.parent.parent)) {
        const object = node.parent.parent.initializer;
        const key = (node.propertyName ?? node.name).getText();
        if (object && native.has(key) && connection(object)) report(bypass, node, "detached database method");
        if (object && tags.has(object.getText()) && /^(raw|lit|literal)$/.test(key)) report(unsafe, node, "detached SQL escape");
      }
      if (ts.isPropertyAccessExpression(node) || ts.isElementAccessExpression(node)) {
        const key = member(node);
        const call = ts.isCallExpression(node.parent) && node.parent.expression === node ? node.parent : undefined;
        const arg = call?.arguments[0];
        if (key && native.has(key) && (connection(node.expression) ||
            (call && /^(query|prepare)$/.test(key) && /^(get|all|run|values|iterate)$/.test(member(call.parent) ?? "")) ||
            (arg && !ts.isRegularExpressionLiteral(node.expression) &&
              (ts.isStringLiteralLikeNode(arg) || ts.isTemplateExpression(arg)) && statements.test(arg.getText())))) {
          // Only the compiler-backed prepare() in the shared driver executes compiled SQL.
          let owner: ts.Node | undefined = node.parent;
          while (owner && !ts.isFunctionLikeDeclaration(owner)) owner = owner.parent;
          const driver = file === "packages/database/index.ts" && key === "query" && call && arg?.getText() === "compiled.sql" &&
            ts.isVariableDeclaration(call.parent) && call.parent.name.getText() === "statement" &&
            owner && ts.isFunctionDeclaration(owner) && owner.name?.text === "prepare" &&
            /\bconst compiled\s*=[^;]*\.compile\(/.test(owner.getText());
          if (!driver) pending.push(async () => {
            const text = arg && await read(arg, "setup");
            if (text && setup(text, catalog)) return;
            if (arg && ts.isTemplateExpression(arg) && /^PRAGMA busy_timeout=$/i.test(arg.head.text) &&
                arg.templateSpans.length === 1 && !arg.templateSpans[0].literal.text &&
                (await checker.getTypeAtLocation(arg.templateSpans[0].expression))?.flags === TypeFlags.Number) return;
            report(bypass, node, "native " + key + ": " + (arg?.getText().trim().slice(0, 65) ?? "detached"));
          });
        }
        if (key === "raw" && (call || tags.has(node.expression.getText()))) {
          pending.push(async () => {
            const text = arg && await read(arg, "fragment");
            if (!call || text === undefined || /[?;]|\b(?:insert(?:\s+or\s+\w+)?\s+into|delete\s+from|update\s+\w+\s+set|replace\s+into)\b/i.test(clean(text)) ||
                (/^\s*(?:select|with)\b/i.test(clean(text)) && !ts.isTemplateSpan(call.parent)))
              report(unsafe, node, "non-structural raw: " + (arg?.getText().slice(0, 90) ?? "detached"));
          });
        }
        if ((key === "lit" || key === "literal") && tags.has(node.expression.getText()) &&
            !(arg && (ts.isStringLiteralLikeNode(arg) || ts.isNumericLiteral(arg))))
          report(unsafe, node, "unbound SQL literal");
      }
      if (ts.isObjectLiteralExpression(node)) {
        const keys = node.properties.map(p => !ts.isSpreadAssignment(p) && p.name?.getText().replace(/["']/g, ""));
        if (keys.includes("sql") && keys.includes("parameters")) report(unsafe, node, "hand-built compiled SQL");
      }
      if (ts.isTaggedTemplateExpression(node) && tags.has(member(node.tag) ?? node.tag.getText())) {
        const t = node.template;
        const text = ts.isTemplateExpression(t) ? t.head.text + t.templateSpans.map(s => "\0" + s.literal.text).join("") : t.text;
        const tokens = clean(text);
        if (tokens.includes("?") || tokens.split("\0").length !== text.split("\0").length)
          report(unsafe, node, "unbound or quoted SQL placeholder");
        if (ts.isTemplateExpression(t) && tokens.trim() === "\0" && ts.isCallExpression(t.templateSpans[0].expression)
            && member(t.templateSpans[0].expression.expression) === "raw") report(unsafe, node, "raw statement wrapper");
      }
      node.forEachChild(visit);
    }
    visit(ast);
    for (const run of pending) await run();
  }
  const row = (id: string, label: string, errors: string[]) => ({
    id, label, pass: errors.length === 0, detail: errors.length ? [...new Set(errors)].sort().join("\n") : "OK",
  });
  return [
    row("WR08", "Application consumers use narrow store ports", access),
    row("WR09", "Application queries use the shared database driver", bypass),
    row("WR10", "SQL values are bound, not interpolated into raw strings", unsafe),
  ];
}
