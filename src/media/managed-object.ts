import { dlopen } from "bun:ffi";
import {
  closeSync, constants, copyFileSync, fchmodSync, fstatSync, fsyncSync, lstatSync, openSync, readFileSync,
  readlinkSync, realpathSync, renameSync, symlinkSync, unlinkSync, writeFileSync, type BigIntStats, promises as fs,
} from "node:fs";
import { randomUUID } from "node:crypto";
import path from "node:path";
import { z } from "zod";
import { adoptedFilePath, adoptedRecordName, adoptedRecordSchema, managedId, managedPath, matchesIdentity, storageRelativePath } from "./storage-paths";

const digits = z.string().regex(/^\d+$/);
const stamp = z.object({dev:digits,ino:digits,size:digits,mtimeNs:z.string().regex(/^-?\d+$/)});
const intent = stamp.extend({
  version:z.literal(1), id:managedId, relativePath:storageRelativePath, contentOwner:z.string().uuid(),
  name:z.string(), source:z.string(), kind:z.enum(["projection","clone"]), original:stamp.optional(),
});
const receipt = intent.extend({ctimeNs:digits});
type Expected = { id?:string; sizeBytes?:number; contentOwner?:string; source?:string };
type Claim = z.infer<typeof intent>;
type Stats = ReturnType<typeof identity>;

function identity(s:BigIntStats) {
  return {dev:String(s.dev),ino:String(s.ino),size:String(s.size),mtimeNs:String(s.mtimeNs)};
}
const entry = (file:string) => lstatSync(file,{bigint:true,throwIfNoEntry:false});
function directory(dir:string) {
  if (!path.isAbsolute(dir) || path.resolve(dir)!==dir || realpathSync(dir)!==dir || !entry(dir)?.isDirectory())
    throw Error("Managed directory traverses a symlink");
}
function sync(dir:string) {
  const fd=openSync(dir,constants.O_DIRECTORY|constants.O_RDONLY|constants.O_NOFOLLOW);
  try { fsyncSync(fd); } finally { closeSync(fd); }
}
function read(file:string) {
  const seen=entry(file);
  if (!seen) return null;
  if (!seen.isFile() || seen.size>65536n) throw Error("Invalid managed ownership record");
  const fd=openSync(file,constants.O_RDONLY|constants.O_NONBLOCK|constants.O_NOFOLLOW);
  try {
    const actual=fstatSync(fd,{bigint:true});
    if (!actual.isFile() || !matchesIdentity(actual,identity(seen))) throw Error("Managed ownership record changed");
    return JSON.parse(readFileSync(fd,"utf8")) as unknown;
  } finally { closeSync(fd); }
}
function owner(root:string) {
  directory(root);
  return z.object({id:z.string().uuid()}).parse(read(path.join(root,".podible-content.json"))).id;
}
function validName(id:string,relative:string) {
  const ext=path.extname(relative);
  return (!ext || /^\.[a-z0-9]{1,16}$/.test(ext)) &&
    (relative===managedPath(id,ext) ||
      (adoptedFilePath.test(relative) && path.basename(path.dirname(relative))===id));
}
function isBookObject(file:string) {
  return /^content(?:\.[a-z0-9]{1,16})?$/.test(path.basename(file));
}
export function managedReceiptPath(object:string) {
  return isBookObject(object) ? path.join(path.dirname(object),adoptedRecordName) : object+".podible-object.json";
}
export function managedObjectRoot(object:string) {
  const root=path.dirname(object);
  if (isBookObject(object)) return path.resolve(root,"../../..");
  return path.basename(path.dirname(root))==="files" && /^[a-f0-9]{2}$/.test(path.basename(root))
    ? path.resolve(root,"../..") : root;
}
function isDownload(root:string,source:string) {
  return source.startsWith(path.join(path.dirname(root),"downloads")+path.sep);
}
// A registered file inside the configured library already belongs to
// that library. Its existing name can stay readable as a projection.
// Never extend that permission to an external source or private metadata.
function libraryEntry(root:string,source:string) {
  const library=path.resolve(root,"../..");
  return root===path.join(library,".podible","content") && source.startsWith(library+path.sep) &&
    path.relative(library,source).split(path.sep).every(part=>part && !part.startsWith("."));
}
function checkRecord(root:string, object:string, record:Claim, expected:Expected) {
  const {source,id,name,relativePath,contentOwner,size}=record;
  if (object!==path.join(root,relativePath) || path.basename(object)!==name || !validName(id,relativePath) ||
      !path.isAbsolute(source) || path.resolve(source)!==source || source.startsWith(root+path.sep) ||
      (record.kind==="projection" ? !isDownload(root,source) && !libraryEntry(root,source) : isDownload(root,source)) ||
      (record.kind==="clone")!==!!record.original ||
      !Number.isSafeInteger(Number(size)) || owner(root)!==contentOwner ||
      (expected.id!==undefined && id!==expected.id) || (expected.sizeBytes!==undefined && String(expected.sizeBytes)!==size) ||
      (expected.contentOwner!==undefined && expected.contentOwner!==contentOwner) ||
      (expected.source!==undefined && expected.source!==source))
    throw Error("Managed object ownership changed");
}
function checked(file:string,claim:Stats,ctime?:string) {
  const found=entry(file);
  if (found && (!found.isFile() || found.nlink!==1n || !matchesIdentity(found,claim) ||
      (found.mode&0o222n)!==0n || (ctime!==undefined && String(found.ctimeNs)!==ctime)))
    throw Error("Managed object collision or changed file");
  return found;
}

// Read-only proof, including when the payload is gone. A download link is
// not needed to keep a previously published object alive after retirement.
export function readManagedObject(contentRoot:string,object:string,expected:Expected={}) {
  directory(path.dirname(object));
  const raw=read(managedReceiptPath(object));
  if (raw===null) return null;
  // Older books have a smaller record and a separate verification path.
  // Only the exact old shape qualifies. Damaged new records must fail.
  if (isBookObject(object) && adoptedRecordSchema.strict().safeParse(raw).success) return null;
  const record=receipt.parse(raw);
  checkRecord(contentRoot,object,record,expected);
  const found=checked(object,record,record.ctimeNs);
  return {...record,sizeBytes:Number(record.size),presence:found ? "present" as const : "missing" as const};
}

// Renaming a verified object into quarantine and back advances ctime.
// The caller owns the rollback fence and supplies its pre-eviction proof.
export function refreshManagedReceipt(root:string,contentOwner:string,object:string,expected:{
  device:string; inode:string; mtimeNs:string; sizeBytes:number; ctimeNs:string;
}) {
  const parent=path.dirname(object);
  directory(parent);
  const file=managedReceiptPath(object);
  const prior=receipt.parse(read(file));
  checkRecord(root,object,prior,{contentOwner,sizeBytes:expected.sizeBytes});
  const current=checked(object,prior);
  if (!current || prior.dev!==expected.device || prior.ino!==expected.inode ||
      prior.mtimeNs!==expected.mtimeNs ||
      (prior.ctimeNs!==expected.ctimeNs && prior.ctimeNs!==String(current.ctimeNs)))
    throw Error("Changed rollback identity");
  if (prior.ctimeNs===String(current.ctimeNs)) return;
  const temporary=file+"-"+randomUUID();
  const fd=openSync(temporary,"wx",0o600);
  try {
    writeFileSync(fd,JSON.stringify({...prior,ctimeNs:String(current.ctimeNs)}));
    fsyncSync(fd);
    renameSync(temporary,file);
    sync(parent);
  } finally {
    closeSync(fd);
    if (entry(temporary)) unlinkSync(temporary);
  }
  if (readManagedObject(root,object,{contentOwner,id:prior.id})?.presence!=="present")
    throw Error("Restored managed file missing");
}

// During restart the exchange may be durable before the final receipt.
// Only the original exact path, claim, inode and read-only mode may resume.
export function resolveManagedSource(contentRoot:string,source:string,allowPending=false) {
  directory(path.dirname(source));
  if (!entry(source)?.isSymbolicLink()) throw Error("Missing managed source projection");
  const object=readlinkSync(source);
  if (!object.startsWith(contentRoot+path.sep) || path.resolve(object)!==object)
    throw Error("Managed source symlink escaped its root");
  const record=readManagedObject(contentRoot,object,{source});
  if (record?.kind==="projection" && record.presence==="present") return object;
  if (!record && allowPending) {
    const pending=intent.parse(read(managedReceiptPath(object)+".pending"));
    checkRecord(contentRoot,object,pending,{source});
    if (pending.kind==="projection" && checked(object,pending)) return object;
  }
  throw Error("Unverified managed source symlink");
}

// Only small, immutable JSON records use link(2) for no-replace publication.
async function install(file:string,value:unknown) {
  const temporary=file+"-"+randomUUID();
  const handle=await fs.open(temporary,"wx",0o600);
  try {
    await handle.writeFile(JSON.stringify(value));
    await handle.sync();
    await fs.link(temporary,file).catch(error=>{ if (error.code!=="EEXIST") throw error; });
    sync(path.dirname(file));
  } finally { await handle.close(); await fs.unlink(temporary); }
}

// A single syscall swaps the regular download and its future symlink. The
// daemon path stays readable across a crash. Never emulate this with a copy
// or two renames that could overwrite a file or leave the source missing.
function atomicRename(source:string,object:string,swap:boolean) {
  if (source.includes("\0") || object.includes("\0")) throw Error("Invalid media path");
  const a=Buffer.from(source+"\0"),b=Buffer.from(object+"\0");
  if (process.platform==="linux") {
    const lib=dlopen("libc.so.6",{renameat2:{args:["i32","cstring","i32","cstring","u32"],returns:"i32"}});
    try { if (lib.symbols.renameat2(-100,a,-100,b,swap?2:1)===0) return; } finally { lib.close(); }
  } else if (process.platform==="darwin") {
    const lib=dlopen("/usr/lib/libSystem.B.dylib",{renamex_np:{args:["cstring","cstring","u32"],returns:"i32"}});
    try { if (lib.symbols.renamex_np(a,b,swap?2:4)===0) return; } finally { lib.close(); }
  }
  throw Error("Cannot atomically rename managed media without overwriting");
}

export function renameNoReplace(source:string,target:string):void {
  atomicRename(source,target,false);
}

type Adoption = { contentRoot:string; source:string; id:string; relativePath:string; sizeBytes:number;
  check?:()=>void; expected?:Stats; external?:boolean };
export async function adoptManagedObject(input:Adoption) {
  const {contentRoot:root,source,id,relativePath,sizeBytes,check=()=>{}}=input;
  const object=path.join(root,relativePath);
  const contentOwner=owner(root);
  if (!validName(managedId.parse(id),storageRelativePath.parse(relativePath)) ||
      !path.isAbsolute(source) || path.resolve(source)!==source || source.startsWith(root+path.sep))
    throw Error("Invalid managed object path");
  directory(path.dirname(source));
  const managed=isDownload(root,source) || (input.external && libraryEntry(root,source));
  if (!managed && !input.external) throw Error("Source escapes managed downloads");
  let parent=root;
  for (const part of relativePath.split("/").slice(0,-1)) {
    parent=path.join(parent,part);
    check();
    await fs.mkdir(parent).catch(error=>{if (error.code!=="EEXIST") throw error;});
    directory(parent);
  }
  check();
  const expected={id,sizeBytes,contentOwner,source};
  const existing=readManagedObject(root,object,expected);
  if (existing) {
    if (existing.presence!=="present") throw Error("Managed object missing");
    if (existing.kind==="projection") resolveManagedSource(root,source);
    else if (!existing.original || !matchesIdentity(entry(source)!,existing.original))
      throw Error("External source changed during adoption");
    return object;
  }
  const file=managedReceiptPath(object), journal=file+".pending";
  if (entry(object) && !entry(journal)) throw Error("Unclaimed managed object collision");
  const linked=entry(source)?.isSymbolicLink();
  if (linked && resolveManagedSource(root,source,true)!==object) throw Error("Substituted source symlink");
  const fd=openSync(linked?object:source,constants.O_RDONLY|constants.O_NOFOLLOW|constants.O_NONBLOCK);
  try {
    const before=fstatSync(fd,{bigint:true});
    if (!before.isFile() || before.size!==BigInt(sizeBytes) || (input.expected && !matchesIdentity(before,input.expected)))
      throw Error("Source size differs from verified metainfo or identity changed");
    if (managed && (before.nlink!==1n || before.dev!==entry(parent)!.dev))
      throw Error("Media adoption needs a unique file on the same filesystem");
    if (!managed) {
      // Foreign files must stay put. A real copy-on-write clone is the only
      // acceptable isolation mechanism for those files.
      check();
      const temp=object+"-"+randomUUID();
      try { copyFileSync(source,temp,constants.COPYFILE_EXCL|constants.COPYFILE_FICLONE_FORCE); }
      catch (error) {
        if (!["ENOTSUP","EOPNOTSUPP","EXDEV","ENOSYS","EINVAL"].includes((error as NodeJS.ErrnoException).code ?? "")) throw error;
        throw Object.assign(new Error("External import requires reflink support. The original file was left in place.",{cause:error}),
          {code:(error as NodeJS.ErrnoException).code});
      }
      try {
        const clone=openSync(temp,constants.O_RDONLY|constants.O_NOFOLLOW|constants.O_NONBLOCK);
        try {
          const info=fstatSync(clone,{bigint:true}), current=entry(source);
          if (!info.isFile() || info.nlink!==1n || info.size!==before.size ||
              !current?.isFile() || !matchesIdentity(current,identity(before)) || current.ctimeNs!==before.ctimeNs)
            throw Error("External source changed during adoption");
          fchmodSync(clone,0o444);
          fsyncSync(clone);
          renameNoReplace(temp,object);
          sync(parent);
        } finally { closeSync(clone); }
      } finally { if (entry(temp)) unlinkSync(temp); }
    }
    const record:Claim={version:1,id,relativePath,contentOwner,source,name:path.basename(object),
      kind:managed?"projection":"clone",...identity(managed?before:entry(object)!),
      ...(!managed ? {original:identity(before)} : {})};
    if (managed && !linked) {
      check();
      await install(journal,record);
      const claim=intent.parse(read(journal));
      checkRecord(root,object,claim,expected);
      if (claim.kind!=="projection" || !matchesIdentity(before,claim)) throw Error("Source identity changed during adoption");
      check();
      directory(parent);
      directory(path.dirname(source));
      const latest=entry(source);
      if (!latest?.isFile() || latest.nlink!==1n || !matchesIdentity(latest,claim))
        throw Error("Source changed during adoption");
      const pending=entry(object);
      if (!pending) symlinkSync(object,object);
      else if (!pending.isSymbolicLink() || readlinkSync(object)!==object)
        throw Error("Managed object collision or changed file");
      try {
        fchmodSync(fd,0o444);
        fsyncSync(fd);
        atomicRename(source,object,true);
      } catch (error) {
        fchmodSync(fd,Number(before.mode & 0o777n));
        throw error;
      }
      sync(parent);
      sync(path.dirname(source));
    }
    check();
    if (managed && (!entry(source)?.isSymbolicLink() || readlinkSync(source)!==object))
      throw Error("Changed source projection");
    const stored=checked(object,record);
    if (!stored || !matchesIdentity(fstatSync(fd,{bigint:true}),identity(before)))
      throw Error("Source changed during adoption");
    await install(file,{...record,ctimeNs:String(stored.ctimeNs)});
    if (readManagedObject(root,object,expected)?.presence!=="present") throw Error("Unverified managed object");
    if (managed) await fs.unlink(journal).catch(error=>{if (error.code!=="ENOENT") throw error;});
    return object;
  } finally { closeSync(fd); }
}
