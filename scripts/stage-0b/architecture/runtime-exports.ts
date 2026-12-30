import { resolve } from "node:path";
import assert from "node:assert/strict";

// An import graph cannot tell whether production uses a particular function
// in a shared file. Mark named function bodies in memory, then let the same
// bundler that resolves the application drop unused code. Never run the build.
const scope = /^(?:packages\/engine\/|src\/worker\/|src\/media\/(?:download-|transfer-|torrent-use\.|book-torrents\.|selected-copies\.)).*\.ts$/;
const probe = "packages/engine/step.ts";

export async function unusedRuntimeFunctions(files: Map<string,string>) {
  const parser = new Bun.Transpiler({loader:"ts",target:"bun",trimUnusedImports:true});
  const modules = new Map<string,string>();
  const methods = new Map<string, { location:string; name:string }>();
  const names = new Map<string,string>();
  for (const [file, source] of files) {
    if (!scope.test(file) && (!file.endsWith(".ts") || !source.includes("class "))) continue;
    // The unused export sits next to a live function. Even a type reference
    // to it must not pass this control.
    const code = file === probe ? source + "\nexport function unusedControl() {}\ntype Control = typeof unusedControl;" : source;
    let js = parser.transformSync(code);
    if (scope.test(file)) js = js.replace(/^export (?:async )?function (\w+)\(.*?\) \{/gm, (head,name) => {
      const key = "PODIBLE_REACH_" + names.size + "_";
      names.set(key,file+"#"+name);
      return head + 'globalThis["'+key+'"];';
    });
    // Bundlers retain all methods on a live class. Rename the declarations
    // in the normalized JS so they cannot count as uses of their own names.
    // The build is inspected as text only. Same-named properties and string
    // keys conservatively count as possible readers.
    if (file === probe) js += `
class ReachControl {
  podibleUsedControl() {}
  podibleUnusedControl() {}
}
new ReachControl().podibleUsedControl();`;
    js = js.replace(/^(?:export )?(?:default )?class (\w+)[^\n]*\{\n[\s\S]*?^\}/gm, (body,owner) =>
      body.replace(/^(  (?:static )?(?:async |get |set )?)([\w$]+)\(/gm,
        (head:string, prefix:string, name:string) => {
          // The database library calls this interface outside the bundle.
          if (name==="constructor" || (file==="packages/database/index.ts" && owner==="CompileOnlyDriver")) return head;
          const key = "PODIBLE_METHOD_" + methods.size + "_";
          methods.set(key,{location:file+"#"+owner+"."+name,name});
          return prefix+key+"(";
        }));
    modules.set(resolve(file),js);
  }
  const manifest = await Bun.file("package.json").json();
  const external = Object.keys({...manifest.dependencies,...manifest.devDependencies}).filter(name=>!name.startsWith("@podible/"));
  const build = await Bun.build({
    root:process.cwd(),target:"bun",entrypoints:["server.ts","src/runtime/worker-entry.ts","scripts/container.ts"],
    external:[...external,"kysely"],
    plugins:[{name:"production functions",setup(builder){
      builder.onLoad({filter:/\.ts$/},({path})=>{
        const contents=modules.get(path);
        if (contents !== undefined) return {contents,loader:"js"};
      });
    }}],
  });
  const live = new Set<string>();
  const references = new Set<string>();
  for (const output of build.outputs) {
    const js = await output.text();
    for (const key of js.match(/PODIBLE_(?:METHOD|REACH)_\d+_/g) ?? []) live.add(key);
    for (const match of js.matchAll(/(?:[."'\x60]|[{,]\s*)([a-zA-Z_$][\w$]*)/g)) references.add(match[1]!);
  }
  const missing = new Set([...names].filter(([key])=>!live.has(key)).map(([,name])=>name));
  for (const [key,{location,name}] of methods) if (live.has(key) && !references.has(name)) missing.add(location);
  assert(missing.delete(probe+"#ReachControl.podibleUnusedControl"),"Unused class method escaped detection");
  assert(references.has("podibleUsedControl") && !missing.has(probe+"#ReachControl.podibleUsedControl"),"Live method missing");
  assert(missing.delete(probe+"#unusedControl"),"Unused engine control survived production bundling");
  assert([...live].some(key=>names.get(key)===probe+"#step"),"Engine step missing from production bundle");
  return [...missing].sort().map(name=>"No production use of "+name);
}
