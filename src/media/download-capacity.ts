export class StoragePressure extends Error {}
export function storagePressure(error:unknown) {
  return error instanceof StoragePressure || (error instanceof Error && "code" in error &&
    (error.code === "ENOSPC" || error.code === "EDQUOT"));
}
