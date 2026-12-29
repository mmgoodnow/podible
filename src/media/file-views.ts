import { type BigIntStats, constants, lstatSync, promises as fs, readlinkSync, realpathSync, symlinkSync } from "node:fs";
import path from "node:path";

type Source = {
  path:string; size:number;
  identity:{device:string; inode:string; mtimeNs:string; ctimeNs:string};
};

// Capture the directory as well as the file. A missing leaf is never
// permission to follow a replacement parent or overwrite anything.
function fileView(source:string,leaf:string,relative:boolean,valid:(stat:BigIntStats)=>boolean) {
  const parent=path.dirname(leaf);
  const before=lstatSync(parent,{bigint:true});
  const target=relative?path.relative(parent,source):source;
  const check=()=>{
    const dir=lstatSync(parent,{bigint:true});
    const stat=lstatSync(source,{bigint:true});
    if (!dir.isDirectory() || realpathSync(parent)!==parent || dir.dev!==before.dev || dir.ino!==before.ino ||
        !stat.isFile() || realpathSync(source)!==source || !valid(stat)) throw Error("Changed view source or directory");
  };
  return {
    leaf,
    restore() { check(); symlinkSync(target,leaf); },
    async create() { check(); await fs.symlink(target,leaf); },
    verify() {
      check();
      if (!lstatSync(leaf).isSymbolicLink() || readlinkSync(leaf)!==target || realpathSync(leaf)!==source)
        throw Error("File view changed");
    },
  };
}

// A shared transfer must never follow a writable file or an alias.
export function readOnlyView(source:Source,leaf:string) {
  const {device,inode,mtimeNs,ctimeNs}=source.identity;
  return fileView(source.path,leaf,false,s=>s.nlink===1n && (s.mode&0o222n)===0n &&
    String(s.dev)===device && String(s.ino)===inode && String(s.mtimeNs)===mtimeNs &&
    String(s.ctimeNs)===ctimeNs && s.size===BigInt(source.size));
}

// A private download can grow. Only its reserved inode is writable.
export function downloadView(source:string,leaf:string,expected:BigIntStats) {
  return fileView(source,leaf,false,s=>s.nlink===1n && s.dev===expected.dev && s.ino===expected.ino);
}

// Relative links keep a published library portable across mount changes.
export function publicationView(source:string,leaf:string,expected:{dev:string;ino:string;size:string}) {
  return fileView(source,leaf,true,s=>String(s.dev)===expected.dev && String(s.ino)===expected.ino &&
    String(s.size)===expected.size);
}

// Request a real reflink. Never retry with a weaker copy mode.
export async function forceReflink(source:string,destination:string) {
  try { await fs.copyFile(source,destination,constants.COPYFILE_EXCL|constants.COPYFILE_FICLONE_FORCE); }
  catch (error) {
    const code=(error as NodeJS.ErrnoException).code;
    if (!code || !["ENOTSUP","EOPNOTSUPP","EXDEV","ENOSYS","EINVAL"].includes(code)) throw error;
    return code;
  }
}
