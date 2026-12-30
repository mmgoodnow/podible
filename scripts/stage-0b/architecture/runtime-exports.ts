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
  const names = new Map<string,string>();
  for (const [file, source] of files) {
    if (!scope.test(file)) continue;
    // The unused export sits next to a live function. Even a type reference
    // to it must not pass this control.
    const code = file === probe ? source + "\nexport function unusedControl() {}\ntype Control = typeof unusedControl;" : source;
    const js = parser.transformSync(code);
    modules.set(resolve(file),js.replace(/^export (?:async )?function (\w+)\(.*?\) \{/gm, (head,name) => {
      const key = "PODIBLE_REACH_" + names.size + "_";
      names.set(key,file+"#"+name);
      return head + 'globalThis["'+key+'"];';
    }));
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
  for (const output of build.outputs)
    for (const key of (await output.text()).match(/PODIBLE_REACH_\d+_/g) ?? []) live.add(key);
  const missing = new Set([...names].filter(([key])=>!live.has(key)).map(([,name])=>name));
  assert(missing.delete(probe+"#unusedControl"),"Unused engine control survived production bundling");
  assert([...live].some(key=>names.get(key)===probe+"#step"),"Engine step missing from production bundle");
  return [...missing].sort().map(name=>"No production use of "+name);
}
