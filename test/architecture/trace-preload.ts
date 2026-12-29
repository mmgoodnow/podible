import type { Database } from "bun:sqlite";
import * as ts from "typescript/unstable/ast";
import { API } from "typescript/unstable/async";
import { afterAll } from "bun:test";
import { relative } from "node:path";
import { AsyncLocalStorage } from "node:async_hooks";

// Preserve the caller across awaits (Error.stack loses the adapter at the
// first suspension). Site identity is lexical, not a function or file allowlist.
let invocation = 0;
type Frame = {site:string; id:number; guarded?:boolean};
const frames = new AsyncLocalStorage<Frame[]>();
const path = () => (frames.getStore() ?? []).map(frame=>frame.site);
const generators = new AsyncLocalStorage<{site?:string}>();
Object.assign(globalThis, {
  architectureWrites(db:Database) {
    // The audit rows participate in the same SQLite savepoints as the writes.
    // Read before each reopen, never from a JS callback that survives rollback.
    const sqlite = db as Database & {function(name:string, callback:()=>string):void};
    sqlite.function("architecture_path",()=>JSON.stringify({
      path:path(), driven:!!generators.getStore(),
      guards:(frames.getStore() ?? []).map(f=>f.guarded ? f.id : null),
    }));
    db.exec("CREATE TEMP TABLE architecture_writes(effect TEXT, identity TEXT, evidence TEXT)");
    const effects = [
      ["reserve","lifecycle_acquisition_items","NEW.reserved=1","NEW.acquisition_id,NEW.item_id"],
      ["link","operations","NEW.kind='acquisition'","NEW.input_json->>'$.acquisitionId',NEW.id,NEW.receipt"],
      ["receipt","lifecycle_events","NEW.event GLOB 'admission:*'","NEW.sequence,NEW.item_id"],
      ["register","lifecycle_transfers","NEW.registration_id IS NOT NULL","NEW.id,NEW.registration_id"],
      ["assign","lifecycle_acquisition_transfers","1","NEW.acquisition_id,NEW.transfer_id"],
      ["pair","lifecycle_source_pairs","1","NEW.acquisition_id,NEW.transfer_id,NEW.release_id"],
      ["activate","lifecycle_publications","NEW.status='active'","NEW.item_id,NEW.version_id"],
    ] as const;
    for (const [effect,table,condition,identity] of effects) {
      for (const event of ["INSERT","UPDATE"]) {
        const changed = event==="INSERT" ? "1" :
          `json_array(${identity}) IS NOT json_array(${identity.replaceAll("NEW.","OLD.")}) OR NOT (${condition.replaceAll("NEW.","OLD.")})`;
        db.exec(`CREATE TEMP TRIGGER trace_${effect}_${event} AFTER ${event} ON main.${table}
          WHEN (${condition}) AND (${changed}) BEGIN
            INSERT INTO architecture_writes VALUES('${effect}',json_array(${identity}),architecture_path());
          END`);
      }
    }
    return {
      collect:()=>db.query<{effect:string;identity:string;evidence:string},[]>(
        "SELECT * FROM architecture_writes ORDER BY rowid").all(),
      persisted:()=>effects.map(([effect,table,condition,identity])=>({
        effect, identities:db.query<{id:string},[]>(
          `SELECT json_array(${identity}) AS id FROM ${table} AS NEW WHERE ${condition}`).all().map(r=>r.id),
      })),
    };
  },
  architecturePath: path,
  architectureGuard(value:unknown) {
    const caller = frames.getStore()?.at(-1);
    if (caller) caller.guarded = true;
    return value;
  },
  architectureGenerators: generators,
  architectureYield: (site:string, value:unknown) => {
    const active = generators.getStore();
    if (active) active.site = site;
    return value;
  },
  architectureCall: (site:string, run:()=>unknown) =>
    frames.run([...(frames.getStore() ?? []),{site,id:++invocation}],run),
});

const api = new API({cwd:process.cwd()});
afterAll(()=>api.close());
const snapshot = await api.updateSnapshot({openProject:process.cwd()+"/tsconfig.json"});
const program = snapshot.getProjects()[0].program;
Bun.plugin({
  name:"controller-trace",
  setup(build) {
    const root = process.cwd().replace(/[.*+?^${}()|[\]\\]/g,"\\$&");
    build.onLoad({filter:new RegExp("^"+root+"/(src|packages)/.*\\.ts$")}, async ({path}) => {
      const file = relative(process.cwd(),path);
      const source = await Bun.file(path).text();
      const ast = await program.getSourceFile(path);
      if (!ast || ast.text !== source) throw Error("Missing or changed source: "+file);
      let output = "", offset = 0;
      function insert(at:number, text:string) {
        output += source.slice(offset,at) + text;
        offset = at;
      }
      function visit(node:ts.Node) {
        // Mark only evaluated guards. A forwarding function, or a check after
        // the mutation, cannot supply the decision for an earlier write.
        if (ts.isIfStatement(node)) {
          const branch = node.thenStatement;
          const exit = ts.isBlock(branch) ? branch.statements.at(-1) : branch;
          if (exit && (ts.isThrowStatement(exit) || ts.isReturnStatement(exit))) {
            insert(node.expression.getStart(),"globalThis.architectureGuard((");
            visit(node.expression);
            insert(node.expression.end,"))");
            visit(branch);
            if (node.elseStatement) visit(node.elseStatement);
            return;
          }
        }
        // A yield* wrapper may adapt a result or inject a domain policy.
        // Attribute the transition to the site actually emitting it.
        if (ts.isYieldExpression(node) && !node.asteriskToken && node.expression) {
          const {line,character} = ast!.getLineAndCharacterOfPosition(node.getStart());
          const site = JSON.stringify(file+":"+(line+1)+":"+(character+1));
          insert(node.expression.getStart(),"globalThis.architectureYield("+site+",");
          visit(node.expression);
          insert(node.expression.end,")");
          return;
        }
        if ((ts.isFunctionDeclaration(node) || ts.isFunctionExpression(node) ||
            ts.isMethodDeclaration(node) || ts.isArrowFunction(node)) && node.body) {
          const body = node.body;
          const block = ts.isBlock(body);
          const async = node.modifiers?.some(m=>m.kind===ts.SyntaxKind.AsyncKeyword);
          const {line,character} = ast!.getLineAndCharacterOfPosition(node.getStart());
          const site = JSON.stringify(file+":"+(line+1)+":"+(character+1));
          if (node.asteriskToken) {
            body.forEachChild(visit);
            return;
          }
          insert(body.getStart()+Number(block), (block ? "return " : "") +
            "globalThis.architectureCall("+site+","+(async ? "async " : "")+"()=>"+(block ? "{" : "("));
          body.forEachChild(visit);
          insert(body.end-Number(block), block ? "});" : "))");
        } else node.forEachChild(visit);
      }
      visit(ast);
      return {contents:output+source.slice(offset),loader:"ts"};
    });
  },
});
