import * as ts from "typescript/unstable/ast";
import { API } from "typescript/unstable/async";
import { afterAll } from "bun:test";
import { relative } from "node:path";
import { AsyncLocalStorage } from "node:async_hooks";

// Preserve the caller across awaits (Error.stack loses the adapter at the
// first suspension). Site identity is lexical, not a function or file allowlist.
const frames = new AsyncLocalStorage<string[]>();
const generators = new AsyncLocalStorage<{site?:string}>();
Object.assign(globalThis, {
  architecturePath: () => frames.getStore() ?? [],
  architectureGenerators: generators,
  architectureYield: (site:string, value:unknown) => {
    const active = generators.getStore();
    if (active) active.site = site;
    return value;
  },
  architectureCall: (site:string, run:()=>unknown) =>
    frames.run([...(frames.getStore() ?? []),site],run),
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
