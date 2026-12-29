import assert from "node:assert/strict";
import { lstat, readFile, readdir, readlink } from "node:fs/promises";
import path from "node:path";
import { chromium } from "playwright";

const server = Bun.spawn([process.execPath,"run","test/fixtures/migration-rehearsal-spa-server.ts"],{stdout:"pipe",stderr:"inherit"});
let browser: Awaited<ReturnType<typeof chromium.launch>> | undefined;
try {
  const reader = server.stdout.getReader();
  const deadline = Date.now() + 15_000;
  let output = "", data: { url: string; legacy: string; managed: string } | undefined;
  while (!data) {
    const chunk = await Promise.race([reader.read(),Bun.sleep(Math.max(1,deadline-Date.now())).then(() => { throw new Error("Migration fixture startup timed out"); })]);
    output += new TextDecoder().decode(chunk.value);
    const found = /REHEARSAL_FIXTURE=(.+)/.exec(output)?.[1];
    if (found) data = JSON.parse(found);
    else if (chunk.done) throw new Error("Migration fixture exited");
  }
  const fixture = data;
  browser = await chromium.launch({ ...(process.env.CI ? {} : {channel:"chrome"}),headless:true });
  const context = await browser.newContext();
  context.setDefaultTimeout(15_000);
  await context.addCookies([{ name:"podible_session",value:"migration-browser-fixture",url:fixture.url,httpOnly:true }]);
  const page = await context.newPage();
  const errors: string[] = [];
  page.on("pageerror",error => errors.push(error.message));
  page.on("response", response => {
    if (response.status() >= 400 && new URL(response.url()).pathname.includes("migration"))
      console.error("Migration fixture HTTP failure", response.status(), new URL(response.url()).pathname);
  });
  await page.goto(new URL("/settings",fixture.url).href);
  const open = () => page.getByRole("navigation",{name:"Settings sections"}).getByRole("button",{name:"Library migration",exact:true}).click();
  await open();
  await page.getByRole("checkbox",{name:/Sonarr/}).uncheck();
  await page.getByRole("button",{name:"Scan and review",exact:true}).click();
  await page.getByRole("heading",{name:"1 title found",exact:true}).waitFor();
  console.log("Migration browser: inventory loaded");
  const nav = page.getByRole("navigation",{name:"Migration steps"});
  await nav.getByRole("button",{name:"Stage a title",exact:true}).click();
  await page.getByLabel("Title",{exact:true}).selectOption("radarr:123");
  await page.getByLabel(/Approved legacy media directory/).fill(fixture.legacy);
  await page.getByRole("button",{name:"Prepare file plan",exact:true}).click();
  await page.getByText(/File plan saved/).waitFor();
  console.log("Migration browser: manifest prepared");
  const base = path.join(fixture.managed,".podible-migration");
  await assert.rejects(lstat(base),{code:"ENOENT"});
  await page.getByRole("button",{name:"Stage files",exact:true}).click();
  await page.getByText(/Staging verified/).waitFor();
  console.log("Migration browser: link staged");
  const [operation] = await readdir(base);
  const staged = path.join(base,operation!,"234.mkv");
  const original = path.join(fixture.legacy,"Movie","film.mkv");
  assert((await lstat(staged)).isSymbolicLink());
  assert.equal(await readlink(staged),original);
  assert.equal(await readFile(staged,"utf8"),"movie bytes");
  assert.equal((await lstat(original)).nlink,1);
  await page.reload();
  await open();
  await nav.getByRole("button",{name:"Stage a title",exact:true}).click();
  await page.getByText(/Staging verified/).waitFor();
  await page.getByRole("button",{name:"Roll back rehearsal",exact:true}).click();
  await page.getByText(/Rehearsal rolled back/).waitFor();
  await assert.rejects(lstat(staged),{code:"ENOENT"});
  assert.equal(await readFile(original,"utf8"),"movie bytes");
  await nav.getByRole("button",{name:"Cutover checklist",exact:true}).click();
  await page.getByRole("heading",{name:"Not ready to switch",exact:true}).waitFor();
  assert.deepEqual(errors,[]);
  console.log("Migration rehearsal Chrome acceptance passed: prepare, verified symlinks, reload, verified rollback, and production handoff gate.");
} finally {
  await browser?.close();
  server.kill("SIGTERM");
  await server.exited;
}
